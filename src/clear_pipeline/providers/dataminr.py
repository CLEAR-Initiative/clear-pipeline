"""Dataminr provider — models + poll client + Redis watermark, consolidated.

All Dataminr integration in one file (Pydantic models for the First Alert API +
the paginated poll client + the Redis last-synced watermark), matching the
providers/ single-file convention (acaps.py, hapi.py, iom_dtm.py). Ported from
clear-pipeline during the Celery→Dagster consolidation.
"""

import logging
import time
from datetime import UTC, datetime, timedelta
from urllib.parse import urlparse

import httpx
import redis
from pydantic import BaseModel

from clear_pipeline.signals.config import settings


# ── Models (Dataminr First Alert API, v1 format) ─────────────────────────────
class EstimatedEventLocation(BaseModel):
    name: str | None = None
    coordinates: list[float] | None = None  # [lat, lon]
    probabilityRadius: float | None = None
    MGRS: str | None = None


class AlertType(BaseModel):
    name: str | None = None


class SubHeadline(BaseModel):
    title: str | None = None
    subHeadlines: str | None = None


class PublicPost(BaseModel):
    href: str | None = None
    text: str | None = None
    translatedText: str | None = None
    media: list[str] | None = None


class ListMatched(BaseModel):
    id: str | None = None
    name: str | None = None
    topicIds: list[str] | None = None


class AlertTopic(BaseModel):
    name: str | None = None
    id: str | None = None


class LinkedAlert(BaseModel):
    parentAlertId: str | None = None
    count: int | None = None


class CorroborationSummary(BaseModel):
    content: str | None = None


class EventCorroboration(BaseModel):
    summary: list[CorroborationSummary] | None = None


class DataminrSignal(BaseModel):
    """A single Dataminr 'alert' — which maps to a CLEAR signal."""

    alertId: str
    alertTimestamp: str  # ISO-8601

    estimatedEventLocation: EstimatedEventLocation | None = None
    alertType: AlertType | None = None
    headline: str | None = None
    subHeadline: SubHeadline | None = None
    publicPost: PublicPost | None = None
    dataminrAlertUrl: str | None = None
    listsMatched: list[ListMatched] | None = None
    alertTopics: list[AlertTopic] | None = None
    linkedAlerts: list[LinkedAlert] | None = None
    termsOfUse: str | None = None
    eventCorroboration: EventCorroboration | None = None


class DataminrAlertsResponse(BaseModel):
    """Top-level response from GET /firstalert/v1/alerts."""

    alerts: list[DataminrSignal] = []
    nextPage: str | None = None

# ── Poll client + watermark ─────────────────────────────────────────────────

logger = logging.getLogger(__name__)

# externalId prefix. The Signal id is uuid5 of the prefixed externalId
# (defs/gx_pipeline/signal_ids.py): never rename it, or the source is re-ided
# and clear-api's (sourceId, externalId) dedupe breaks.
ID_PREFIX = "dataminr:"

_redis = redis.from_url(settings.redis_url, decode_responses=True)

# Rate limit: track requests per minute via Redis
RATE_LIMIT_KEY = "dataminr:rate_limit"
RATE_LIMIT_WINDOW = 60  # seconds
RATE_LIMIT_MAX_REQUESTS = 20  # max requests per window (conservative)


def _wait_for_rate_limit() -> None:
    """Block until we're under the rate limit."""
    while True:
        current = _redis.get(RATE_LIMIT_KEY)
        if current is None or int(current) < RATE_LIMIT_MAX_REQUESTS:
            break
        ttl = _redis.ttl(RATE_LIMIT_KEY)
        wait = max(ttl, 1)
        logger.warning("[DATAMINR] rate limit reached (%s/%d), waiting %ds", current, RATE_LIMIT_MAX_REQUESTS, wait)
        time.sleep(wait)


def _record_request() -> None:
    """Increment the rate limit counter."""
    pipe = _redis.pipeline()
    pipe.incr(RATE_LIMIT_KEY)
    pipe.expire(RATE_LIMIT_KEY, RATE_LIMIT_WINDOW)
    pipe.execute()


def _request_with_rate_limit(method: str, url: str, token: str, auth_scheme: str = "Bearer", **kwargs) -> httpx.Response:
    """Make an HTTP request with rate limiting and retry on 429."""
    _wait_for_rate_limit()
    _record_request()

    headers = {
        "Accept": "application/json",
        "Authorization": f"{auth_scheme} {token}",
        **(kwargs.pop("headers", {})),
    }

    resp = httpx.request(method, url, headers=headers, timeout=kwargs.pop("timeout", 60), **kwargs)

    if resp.status_code == 429:
        retry_after = int(resp.headers.get("Retry-After", "30"))
        logger.warning("[DATAMINR] 429 rate limited, backing off %ds", retry_after)
        time.sleep(retry_after)
        _wait_for_rate_limit()
        _record_request()
        resp = httpx.request(method, url, headers=headers, timeout=60)

    return resp


# ═══════════════════════════════════════════════════════════════════════════════
# Current API (api.dataminr.com)
# ═══════════════════════════════════════════════════════════════════════════════

def _get_token() -> str:
    """Get a valid Dataminr access token (current API), refreshing from API if expired."""
    cached = _redis.get("dataminr:token")
    if cached:
        return cached

    logger.info("[DATAMINR] Fetching new access token (current API)")
    _wait_for_rate_limit()
    _record_request()

    resp = httpx.post(
        settings.dataminr_auth_url,
        data={
            "grant_type": "api_key",
            "client_id": settings.dataminr_client_id,
            "client_secret": settings.dataminr_client_secret,
        },
        headers={
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        timeout=30,
    )
    resp.raise_for_status()
    body = resp.json()
    logger.debug("[DATAMINR] auth response keys: %s", list(body.keys()))
    token = body.get("dmaToken") or body.get("token") or body.get("access_token")
    if not token:
        raise RuntimeError(f"No token in Dataminr auth response: {list(body.keys())}")
    _redis.setex("dataminr:token", settings.dataminr_token_ttl, token)
    logger.info("[DATAMINR] token cached (TTL=%ds)", settings.dataminr_token_ttl)
    return token


def _fetch_signals_current(since: datetime) -> list[DataminrSignal]:
    """Fetch signals using the current API (api.dataminr.com)."""
    token = _get_token()

    all_signals: list[DataminrSignal] = []
    # Alert ids appended during THIS poll — see the dedup comment below.
    seen_this_poll: set[str] = set()
    latest_seen: datetime | None = None
    url: str | None = settings.dataminr_alerts_url
    page = 0

    while url and page < settings.max_pages_per_poll:
        page += 1
        logger.info("[DATAMINR] Fetching page %d (url=%s...)", page, url[:80])

        resp = _request_with_rate_limit("GET", url, token)

        if resp.status_code == 401:
            _redis.delete("dataminr:token")
            token = _get_token()
            resp = _request_with_rate_limit("GET", url, token)

        resp.raise_for_status()
        data = DataminrAlertsResponse.model_validate(resp.json())

        for signal in data.alerts:
            try:
                ts = datetime.fromisoformat(signal.alertTimestamp.replace("Z", "+00:00"))
            except (ValueError, AttributeError):
                continue

            if latest_seen is None or ts > latest_seen:
                latest_seen = ts

            if ts < since:
                logger.info("[DATAMINR] Reached signals before %s, stopping pagination", since.isoformat())
                url = None
                break

            # The seen-set is READ here and written only by mark_seen(), after
            # createSignal has confirmed the signal. Writing it at fetch time
            # made a record that failed to persist unreachable: the ingest
            # factory holds the watermark for a retry, but the re-poll skipped
            # the record as already seen, and the first poll that then succeeded
            # advanced the watermark past it for good (clear #1821).
            # `seen_this_poll` keeps the within-poll guarantee the Redis write
            # used to provide, since one alert can appear on two pages.
            if signal.alertId in seen_this_poll or _redis.exists(
                f"dataminr:seen:{signal.alertId}"
            ):
                continue

            seen_this_poll.add(signal.alertId)
            all_signals.append(signal)

        else:
            next_page = data.nextPage
            if next_page:
                if next_page.startswith("http"):
                    url = next_page
                elif next_page.startswith("/"):
                    if not next_page.startswith("/firstalert"):
                        next_page = f"/firstalert{next_page}"
                    parsed = urlparse(settings.dataminr_alerts_url)
                    base_url = f"{parsed.scheme}://{parsed.netloc}"
                    url = f"{base_url}{next_page}"
                else:
                    url = f"{settings.dataminr_alerts_url}?nextPage={next_page}"
            else:
                url = None

    if page >= settings.max_pages_per_poll:
        logger.warning("[DATAMINR] Hit max page cap (%d), some older signals may be missed", settings.max_pages_per_poll)

    if latest_seen:
        # Watermark is advanced by the ingest asset AFTER signals are persisted
        # (see factory.py), not here — so a mid-batch failure can't strand
        # un-created signals behind an advanced watermark.
        logger.info("[DATAMINR] latest alert seen: %s (watermark advanced post-persist)", latest_seen.isoformat())

    logger.info("[DATAMINR] Fetched %d new signals from current API (across %d pages)", len(all_signals), page)
    return all_signals


# ═══════════════════════════════════════════════════════════════════════════════
# Legacy API (firstalert-api.dataminr.com)
# ═══════════════════════════════════════════════════════════════════════════════

def _get_legacy_token() -> str:
    """Get a valid Dataminr access token (legacy API)."""
    cached = _redis.get("dataminr:legacy_token")
    if cached:
        return cached

    if not settings.dataminr_legacy_user_id or not settings.dataminr_legacy_password:
        raise RuntimeError(
            "Legacy API credentials not configured. "
            "Set DATAMINR_LEGACY_USER_ID and DATAMINR_LEGACY_PASSWORD in .env"
        )

    logger.info("[DATAMINR] Fetching new access token (legacy API)")
    _wait_for_rate_limit()
    _record_request()

    auth_url = f"{settings.dataminr_legacy_base_url}/auth/1/userAuthorization"
    resp = httpx.post(
        auth_url,
        data={
            "grant_type": "api_key",
            "scope": "first_alert_api",
            "api_user_id": settings.dataminr_legacy_user_id,
            "api_password": settings.dataminr_legacy_password,
        },
        headers={
            "Accept": "application/json",
            "Content-Type": "application/x-www-form-urlencoded",
        },
        timeout=30,
    )
    resp.raise_for_status()
    body = resp.json()
    token = body.get("authorizationToken")
    if not token:
        raise RuntimeError(f"No authorizationToken in legacy auth response: {list(body.keys())}")

    # Compute TTL from expirationTime (ms since epoch) or default 1h
    expiration_time = body.get("expirationTime")
    if expiration_time:
        expires_in = max(int(expiration_time / 1000 - datetime.now(UTC).timestamp()), 300)
    else:
        expires_in = 3600

    _redis.setex("dataminr:legacy_token", expires_in, token)
    logger.info("[DATAMINR] legacy token cached (TTL=%ds)", expires_in)
    return token


def _convert_legacy_alert(alert: dict) -> DataminrSignal | None:
    """Convert a legacy API alert dict into a DataminrSignal model.

    Legacy format differences:
    - estimatedEventLocation is an array [name, lat, lng, radius, mgrs]
    - eventTime is milliseconds since epoch (not ISO string)
    - publicPost carries the source link as `link`, not `href`
    - alertId field name is the same
    """
    alert_id = alert.get("alertId")
    if not alert_id:
        return None

    # Convert eventTime (ms epoch) to ISO string
    event_time = alert.get("eventTime")
    if event_time:
        alert_timestamp = datetime.fromtimestamp(event_time / 1000, tz=UTC).isoformat()
    else:
        alert_timestamp = datetime.now(UTC).isoformat()

    # Convert location array to object
    location = None
    loc_data = alert.get("estimatedEventLocation", [])
    if isinstance(loc_data, list) and len(loc_data) >= 3:
        try:
            lat = float(loc_data[1])
            lng = float(loc_data[2])
            location = EstimatedEventLocation(
                name=loc_data[0] if loc_data[0] else None,
                coordinates=[lat, lng],
                probabilityRadius=float(loc_data[3]) if len(loc_data) > 3 and loc_data[3] else None,
                MGRS=loc_data[4] if len(loc_data) > 4 else None,
            )
        except (ValueError, IndexError):
            pass

    # Without this the source link is dropped: PublicPost only knows `href`.
    public_post = alert.get("publicPost")
    if isinstance(public_post, dict) and not public_post.get("href") and public_post.get("link"):
        public_post = {**public_post, "href": public_post["link"]}

    return DataminrSignal(
        alertId=alert_id,
        alertTimestamp=alert_timestamp,
        estimatedEventLocation=location,
        headline=alert.get("headline"),
        subHeadline=alert.get("subHeadline"),
        publicPost=public_post,
        alertType=alert.get("alertType"),
        dataminrAlertUrl=alert.get("firstAlertURL"),
        listsMatched=alert.get("alertLists"),
        alertTopics=alert.get("alertTopics"),
        linkedAlerts=alert.get("linkedAlerts"),
        termsOfUse=alert.get("termsOfUse"),
    )


def _fetch_signals_legacy(since: datetime) -> list[DataminrSignal]:
    """Fetch signals using the legacy API (firstalert-api.dataminr.com)."""
    token = _get_legacy_token()

    all_signals: list[DataminrSignal] = []
    # Alert ids appended during THIS poll — see the dedup comment below.
    seen_this_poll: set[str] = set()
    latest_seen: datetime | None = None
    alerts_url = f"{settings.dataminr_legacy_base_url}/alerts/1/alerts"
    page = 0
    cursor_from: str | None = None

    while page < settings.max_pages_per_poll:
        page += 1

        params: dict = {"alertversion": str(settings.dataminr_alert_version)}
        if cursor_from:
            params["from"] = cursor_from

        logger.info("[DATAMINR] Fetching legacy page %d", page)

        resp = _request_with_rate_limit("GET", alerts_url, token, auth_scheme="DmAuth", params=params)

        if resp.status_code == 401:
            _redis.delete("dataminr:legacy_token")
            token = _get_legacy_token()
            resp = _request_with_rate_limit("GET", alerts_url, token, auth_scheme="DmAuth", params=params)

        resp.raise_for_status()
        data = resp.json()
        alerts = data.get("alerts", [])
        cursor_to = data.get("to")

        if not alerts:
            break

        for raw_alert in alerts:
            signal = _convert_legacy_alert(raw_alert)
            if not signal:
                continue

            try:
                ts = datetime.fromisoformat(signal.alertTimestamp.replace("Z", "+00:00"))
            except (ValueError, AttributeError):
                continue

            if latest_seen is None or ts > latest_seen:
                latest_seen = ts

            if ts < since:
                logger.info("[DATAMINR] Reached signals before %s, stopping legacy pagination", since.isoformat())
                cursor_to = None
                break

            # The seen-set is READ here and written only by mark_seen(), after
            # createSignal has confirmed the signal. Writing it at fetch time
            # made a record that failed to persist unreachable: the ingest
            # factory holds the watermark for a retry, but the re-poll skipped
            # the record as already seen, and the first poll that then succeeded
            # advanced the watermark past it for good (clear #1821).
            # `seen_this_poll` keeps the within-poll guarantee the Redis write
            # used to provide, since one alert can appear on two pages.
            if signal.alertId in seen_this_poll or _redis.exists(
                f"dataminr:seen:{signal.alertId}"
            ):
                continue

            seen_this_poll.add(signal.alertId)
            all_signals.append(signal)

        if not cursor_to:
            break
        cursor_from = cursor_to

    if latest_seen:
        # Watermark advanced post-persist by the ingest asset (see factory.py).
        logger.info("[DATAMINR] latest alert seen: %s (legacy; watermark advanced post-persist)", latest_seen.isoformat())

    logger.info("[DATAMINR] Fetched %d new signals from legacy API (across %d pages)", len(all_signals), page)
    return all_signals


# ═══════════════════════════════════════════════════════════════════════════════
# Public API — auto-fallback from current to legacy
# ═══════════════════════════════════════════════════════════════════════════════

def fetch_signals(since: datetime | None = None) -> list[DataminrSignal]:
    """
    Fetch signals from Dataminr within a time window.

    Uses the current API by default, falling back to legacy API on failure.
    Set DATAMINR_USE_LEGACY=true to force legacy API.

    Deduplicates against Redis seen-set.
    Respects rate limits with backoff on 429.
    """
    if since is None:
        since = datetime.now(UTC) - timedelta(days=settings.initial_lookback_days)

    if settings.dataminr_use_legacy:
        logger.info("[DATAMINR] Using legacy API (forced via config)")
        return _fetch_signals_legacy(since)

    try:
        return _fetch_signals_current(since)
    except Exception as e:
        logger.warning("[DATAMINR] Current API failed (%s), falling back to legacy API", e)

        # Check if legacy credentials are configured
        if not settings.dataminr_legacy_user_id or not settings.dataminr_legacy_password:
            logger.error("[DATAMINR] Legacy API credentials not configured, cannot fallback")
            raise

        try:
            return _fetch_signals_legacy(since)
        except Exception as legacy_err:
            logger.error("[DATAMINR] Legacy API also failed: %s", legacy_err)
            raise


def mark_seen(alert_id: str) -> None:
    """Mark an alert ingested (Redis seen-set) — called only after createSignal
    is confirmed, so a failed persistence leaves the alert eligible for re-poll."""
    _redis.setex(f"dataminr:seen:{alert_id}", settings.dedup_ttl_hours * 3600, "1")


def get_last_synced() -> datetime | None:
    """Get the last synced timestamp from Redis."""
    val = _redis.get("dataminr:last_synced")
    if val:
        return datetime.fromisoformat(val)
    return None


def set_last_synced(ts: datetime) -> None:
    """Store the last synced timestamp in Redis."""
    _redis.set("dataminr:last_synced", ts.isoformat())
