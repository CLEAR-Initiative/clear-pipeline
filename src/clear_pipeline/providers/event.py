"""Event provider — grouping (district + type), event-type stats, and admin-2 resolution.

Consolidated from clear-pipeline event / event_grouping_v2 / event_type_stats /
admin_resolver, plus the EventRewrite result model.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, TypedDict

import redis
from pydantic import BaseModel

from clear_pipeline.providers import clear_api as graphql
from clear_pipeline.providers.classify import (
    SignalClassification,
    code_to_level2_map,
    code_to_level3_map,
)
from clear_pipeline.providers.clear_api import (
    create_event,
    get_events,
    update_event,
)
from clear_pipeline.providers.llm import make_llm_provider
from clear_pipeline.providers.prompts.rewrite import (
    SYSTEM_PROMPT as REWRITE_SYSTEM,
)
from clear_pipeline.providers.prompts.rewrite import (
    apply_type_label,
    build_rewrite_prompt,
    clean_event_title,
    glide_level_3,
    prompt_event_type,
    type_label,
)
from clear_pipeline.providers.redis_lock import redis_lock
from clear_pipeline.providers.signal import (
    earliest_onset_iso,
    extract_casualties_from_text,
    extract_event_start_from_text,
    extract_population_affected_from_text,
)
from clear_pipeline.signals.config import settings

logger = logging.getLogger(__name__)


class EventRewrite(BaseModel):
    """Output from the event-rewrite LLM call (text polish + fallbacks)."""

    title: str
    description: str
    severity: int | None = None
    population_displaced: int | None = None
    """Event onset (when the real-world event STARTED) as an ISO-8601 date
    (YYYY-MM-DD), inferred across the event's signals — the LLM fallback for
    `startedAt` when the regex extractor can't parse it. Null when no signal
    indicates a start date."""
    start_date: str | None = None


# ── Event-type stats (ACLED percentiles) ─────────────────────────────────────
_STATS_PATH = Path(__file__).resolve().parent / "data" / "acled_event_type_stats.json"


class _PercentileStats(TypedDict):
    max: float
    median: float
    min: float
    q25: float
    q75: float


class _EventTypeStats(TypedDict, total=False):
    event_count: int
    fatalities: _PercentileStats
    population_1km: _PercentileStats
    population_2km: _PercentileStats
    population_5km: _PercentileStats


def _normalize_key(s: str) -> str:
    """Normalise a level_3 / sub_event_type string for lookup.

    JSON keys are lowercase with " / " around slashes (e.g.
    "abduction / forced disappearance"); ACLED's API returns
    "Abduction/forced disappearance". Normalise both to the JSON form.
    """
    if not s:
        return ""
    lowered = s.strip().lower().replace("/", " / ")
    return " ".join(lowered.split())


def _load_stats() -> dict[str, _EventTypeStats]:
    try:
        with _STATS_PATH.open("r", encoding="utf-8") as f:
            raw: dict[str, _EventTypeStats] = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        logger.error("[EVENT-STATS] Failed to load %s: %s", _STATS_PATH, e)
        return {}

    return {_normalize_key(k): v for k, v in raw.items()}


# Loaded once at module import — small file (~24 entries).
_STATS: dict[str, _EventTypeStats] = _load_stats()


class EventTypeStats(TypedDict):
    casualties: int | None
    population_affected: int | None


def get_stats_for_event_type(event_type: str) -> EventTypeStats:
    """Return (q75 fatalities, median population_1km) for a level_3 / sub-type.

    Both values may be None when the event_type is unknown to the stats file
    (e.g. natural-hazard types — flood, earthquake — currently have no
    entries) or when the stat itself is 0/None. Callers should treat None
    as "no fallback available" and skip the field rather than write 0.
    """
    if not event_type:
        return {"casualties": None, "population_affected": None}

    key = _normalize_key(event_type)
    stats = _STATS.get(key)
    if not stats:
        logger.debug(
            "[EVENT-STATS] No stats for event_type=%r (key=%r)",
            event_type, key,
        )
        return {"casualties": None, "population_affected": None}

    fatalities = stats.get("fatalities") or {}
    pop_1km = stats.get("population_1km") or {}

    q75_fatalities = fatalities.get("q75")
    median_pop = pop_1km.get("median")

    return {
        "casualties": int(q75_fatalities) if q75_fatalities and q75_fatalities > 0 else None,
        "population_affected": int(median_pop) if median_pop and median_pop > 0 else None,
    }

# ── Admin-2 resolution ───────────────────────────────────────────────────────


# location_id → level, cached across the worker process lifetime
_level_cache: dict[str, int] = {}
# location_id → admin-2 location id (or None if unresolvable)
_admin2_cache: dict[str, str | None] = {}


def resolve_admin2(location: dict[str, Any] | None) -> str | None:
    """Return the level-2 district id for a location dict, or None if unresolvable.

    The location dict must come from a GraphQL query that selects
    `id`, `level`, and `ancestorIds`. If a higher-level ancestor needs to be
    checked, we fetch it lazily and cache the result.
    """
    if not location or not location.get("id"):
        return None

    loc_id = location["id"]
    if loc_id in _admin2_cache:
        return _admin2_cache[loc_id]

    level = location.get("level")
    ancestor_ids: list[str] = location.get("ancestorIds") or []

    admin2_id: str | None = None

    if level == 2:
        admin2_id = loc_id
    elif level is not None and level > 2:
        # Walk ancestors looking for the level-2 one
        admin2_id = _find_level2_among(ancestor_ids)
    # level < 2: country/state is too broad for our clustering key; skip
    elif level is not None and level < 2:
        admin2_id = None
    else:
        # No level info — fall back to scanning ancestors
        admin2_id = _find_level2_among(ancestor_ids)

    _level_cache[loc_id] = level or -1
    _admin2_cache[loc_id] = admin2_id
    logger.debug(
        "[ADMIN2] %s (level=%s) → admin2=%s",
        location.get("name") or loc_id, level, admin2_id,
    )
    return admin2_id


def _find_level2_among(ids: list[str]) -> str | None:
    """Fetch unknown-level ancestors and return the id of the level-2 one."""
    if not ids:
        return None

    unknown = [i for i in ids if i not in _level_cache]
    if unknown:
        # Fetch each one — small N, fine for now. If this becomes a hot path,
        # add a bulk `locationsByIds` query.
        for lid in unknown:
            data = graphql.get_location_with_geometry(lid)
            if data:
                _level_cache[lid] = int(data.get("level") or -1)
            else:
                _level_cache[lid] = -1

    for lid in ids:
        if _level_cache.get(lid) == 2:
            return lid
    return None


# location_id → name, for the districts grouping keys on.
_area_name_cache: dict[str, str] = {}


# A location's level when it is a whole country.
COUNTRY_LEVEL = 0


def _event_area_name(admin2_id: str | None, primary: dict[str, Any] | None) -> str | None:
    """The name of the area an event covers, for the rewrite prompt.

    With a district, the event's location IS that district, so its name is the
    answer: never the finer place (a town, a landmark) one signal was geocoded
    to. Without a district, the event takes the signal's own location (a state,
    a country), and so does the name. None when the district's name cannot be
    read: the prompt then says the location is unknown, which is better than a
    wrong town.
    """
    if not admin2_id:
        # A country is never named: every reader works on one country.
        if not primary or primary.get("level") == COUNTRY_LEVEL:
            return None
        return primary.get("name")
    if primary and primary.get("id") == admin2_id:
        return primary.get("name")
    if admin2_id in _area_name_cache:
        return _area_name_cache[admin2_id]
    try:
        name = (graphql.get_location_canonical(admin2_id) or {}).get("name")
    except Exception as e:  # noqa: BLE001 — a title without a place beats a lost signal
        logger.warning("[GROUPING] Could not read the name of district %s: %s", admin2_id, e)
        return None
    if name:
        _area_name_cache[admin2_id] = name
    return name


def pick_primary_location(signal: dict[str, Any]) -> dict[str, Any] | None:
    """From a signal dict (result of createSignal), pick the single most
    specific resolved location to use for clustering. Priority:
    origin > general > destination."""
    for key in ("originLocation", "generalLocation", "destinationLocation"):
        loc = signal.get(key)
        if loc and loc.get("id"):
            return loc
    return None


def resolve_signal_admin2(created_signal: dict[str, Any]) -> str | None:
    """Convenience: pick the primary location off a createSignal result and
    walk it to its admin-2 district id."""
    loc = pick_primary_location(created_signal)
    if not loc:
        return None
    return resolve_admin2(loc)

# ── Grouping v2 (district + type) ────────────────────────────────────────────


_redis = redis.from_url(settings.redis_url, decode_responses=True)

ACTIVE_EVENTS_CACHE_KEY = "events:active:v2"
ACTIVE_EVENTS_TTL = 300  # 5 min
# How long an event stays "active" for incoming signals to attach to: while the
# latest EVENT date among its signals (when the incident happened: `startDate`,
# else `publishedAt`) is within this many days of now. Beyond it, a new signal
# creates a fresh event instead of merging into an old one. Shorter window =
# more distinct events, less risk of unrelated incidents getting grouped just
# because they share district + level-3 type.
ACTIVE_EVENTS_WINDOW_DAYS = 3


def _compute_event_severity(
    signals: list[dict],
    claude_fallback: int | None,
) -> int | None:
    """Event-level severity rule:
    - The MAX of the signals that have a source severity: an event is as severe
      as its most severe report (null = unknown, not low — an unknown-severity
      signal still belongs to the event, it just isn't counted). Clamp to 1-5.
    - Fall back to the Claude estimate ONLY when NO signal has a severity (it may
      itself be None → event severity stays null).

    Reading only known values matters after #95, where null severity is common
    (Darfur24 news, ACLED with no fatalities, unmapped GDACS).
    """
    known = [s["severity"] for s in signals if s.get("severity") is not None]
    if known:
        return max(1, min(5, max(known)))
    return claude_fallback


def _resolve_actual_casualties(
    created_signal: dict[str, Any] | None,
    signal_title: str | None,
    signal_description: str | None,
) -> int | None:
    """Pick the best 'actual' casualty count for a signal:

      1. The structured value the source/builder set (signal.casualties on
         the GraphQL result — e.g. ACLED's `fatalities`, or Dataminr's
         build-time regex extraction).
      2. Regex extraction from title + description as a backstop for sources
         whose builders don't run the extraction (GDACS, manual signals).

    Returns None when neither yields a number — the caller is expected to
    fall through to the per-event-type historical lookup.
    """
    if created_signal:
        source_value = created_signal.get("casualties")
        if source_value is not None:
            return source_value
    return extract_casualties_from_text(signal_title, signal_description)


def _stats_for_glide(glide_code: str | None) -> dict:
    """Resolve (q75 fatalities, median pop_1km) for a glide code via its
    level_3 sub-type. Returns {casualties, population_affected} with None
    for either field when the glide code's level_3 isn't in the stats file
    (e.g. natural-hazard types currently have no entries)."""
    if not glide_code:
        return {"casualties": None, "population_affected": None}
    code_l3 = code_to_level3_map()
    level_3 = code_l3.get(glide_code)
    if not level_3:
        return {"casualties": None, "population_affected": None}
    return get_stats_for_event_type(level_3)


def _resolve_signal_stats(
    actual_casualties: int | None,
    actual_population: int | None,
    glide_code: str | None,
) -> dict:
    """Per-signal stats with a 2-tier chain (no invented constant):
      1. Raw-extracted actual from the source (ACLED fatalities, GDACS
         population_affected, Dataminr/manual regex).
      2. Per-event-type historical lookup via the signal's level_3 sub-type
         (q75 fatalities / median pop_1km).

    Both casualties and populationAffected stay None when neither tier yields
    a number — we no longer fabricate a last-resort population constant; the
    field is left null so "unknown" is honestly null, not an invented estimate.
    """
    fallback = _stats_for_glide(glide_code)

    casualties: int | None
    if actual_casualties is not None:
        casualties = actual_casualties
    elif fallback["casualties"] is not None:
        casualties = fallback["casualties"]
    else:
        casualties = None

    population: int | None
    if actual_population is not None:
        population = actual_population
    elif fallback["population_affected"] is not None:
        population = fallback["population_affected"]
    else:
        population = None

    return {"casualties": casualties, "population_affected": population}


def _merge_event_stats(target: dict, resolved: dict) -> dict:
    """Compute the new (casualties, populationAffected) for an event after a
    new signal is attached.

    First-signal semantics is handled at the call site (new event creation
    passes resolved values through directly). For subsequent signals here,
    the rule is:
      - casualties: existing + new_resolved (sum across attached signals)
      - populationAffected: max(existing, new_resolved)

    Returns a dict suitable for splicing into update_event input — only
    populated when at least one of the two stats is non-zero. Note:
    casualties summing is delta-based; if the same celery task retries after
    a partial failure the running total may double-count. The signalEvents
    unique constraint prevents the underlying signal from actually attaching
    twice, but the population fields are absolute writes.
    """
    new_casualties = resolved["casualties"] or 0
    new_pop = resolved["population_affected"] or 0

    existing_casualties = target.get("casualties") or 0
    existing_pop_raw = target.get("populationAffected")
    try:
        existing_pop = int(existing_pop_raw) if existing_pop_raw is not None else 0
    except (TypeError, ValueError):
        existing_pop = 0

    out: dict = {}
    total_casualties = existing_casualties + new_casualties
    if total_casualties > 0:
        out["casualties"] = total_casualties

    max_pop = max(existing_pop, new_pop)
    if max_pop > 0:
        out["populationAffected"] = str(max_pop)
    return out


def _resolve_population_displaced(claude_value: int | None) -> int | None:
    """Displacement count from the rewrite pass's text extraction, or None.

    We no longer fall back to an invented constant (the old 1670 default):
    when the signal text gives no positive figure, displacement is genuinely
    unknown and is left null rather than fabricated. (The DTM-from-location-
    metadata tier was already removed — district-wide totals over-attribute to
    a single event.)
    """
    if claude_value is not None and claude_value > 0:
        return int(claude_value)

    logger.info("[GROUPING] populationDisplaced unknown — leaving null (not invented)")
    return None


def _get_active_events() -> list[dict]:
    """Events whose newest Signal was published within the last
    ACTIVE_EVENTS_WINDOW_DAYS (3 days) — inside the 14-day stale-alert archival
    cutoff, so we don't cluster into an event whose alert the nightly job is
    about to archive. A superset of the open events: a signal's event date is
    not after its publication, so an event whose latest event date is in the
    window was also published in it. `_open_by_event_date` narrows it."""
    cached = _redis.get(ACTIVE_EVENTS_CACHE_KEY)
    if cached:
        return json.loads(cached)

    cutoff = datetime.now(UTC) - timedelta(days=ACTIVE_EVENTS_WINDOW_DAYS)
    # Bound the fetch SERVER-SIDE: ask clear-api for only the window, instead of
    # pulling the whole events table and filtering here. The full-table fetch (+
    # translation includes), re-run on every cache-miss as the drain grows the
    # table, once ran clear-api to 6.2 GB and OOM-killed dev-app (2026-10-20).
    events = get_events(last_signal_since=cutoff.isoformat())
    # Belt-and-suspenders: re-apply the window client-side (handles any row the
    # server filter can't bound, e.g. a null lastSignalCreatedAt falling back to
    # validFrom) and keep the total/kept log line.
    recent: list[dict] = []
    for e in events:
        try:
            last = e.get("lastSignalCreatedAt") or e.get("validFrom") or ""
            ts = datetime.fromisoformat(last.replace("Z", "+00:00"))
            if ts >= cutoff:
                recent.append(e)
        except (ValueError, AttributeError):
            # Don't silently drop parseable-but-weird dates
            recent.append(e)

    _redis.setex(ACTIVE_EVENTS_CACHE_KEY, ACTIVE_EVENTS_TTL, json.dumps(recent))
    logger.info(
        "[GROUPING] Cached %d active events (of %d total, %dd window)",
        len(recent), len(events), ACTIVE_EVENTS_WINDOW_DAYS,
    )
    return recent


def _invalidate_events_cache() -> None:
    _redis.delete(ACTIVE_EVENTS_CACHE_KEY)


def _event_matches(event: dict, target_admin2: str, target_code: str) -> bool:
    """True iff the event's primary location resolves to `target_admin2` AND
    its PRIMARY type (`types[0]`) is the glide code `target_code`.

    The key is the level-3 type. Each code is one level-3 entry of the taxonomy,
    so the code is compared rather than the level-3 name, which is not unique
    ("other" is both `po` under conflict and `ot` under natural hazard)."""
    types: list[str] = event.get("types") or []
    if not types:
        return False

    # Match on the PRIMARY type only. Events are grouped and locked by their primary
    # code (see group_signal's lock_key = group:v3:{admin2}:{glide_code}); matching a
    # SECONDARY multilabel code here would merge events the create path keeps apart.
    if types[0] != target_code:
        return False

    # Event location — pick the first non-null, resolve its admin-2
    for key in ("originLocation", "generalLocation", "destinationLocation"):
        loc = event.get(key)
        if not loc:
            continue
        admin2 = resolve_admin2(loc)
        if admin2 == target_admin2:
            return True
    return False


def _later_iso(current: str | None, candidate: str) -> str:
    """The later of two ISO-8601 timestamps, returned as given. Parsed rather
    than compared as strings: clear-api returns `...000Z` while signals carry
    `+00:00` or no offset (read as UTC). Falls back to `candidate` when
    `current` is missing and to whichever side parses when the other doesn't.
    """
    def parse(v: str) -> datetime | None:
        try:
            dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt if dt.tzinfo else dt.replace(tzinfo=UTC)

    if not current or (cur := parse(current)) is None:
        return candidate
    cand = parse(candidate)
    return candidate if cand is not None and cand > cur else current


def _day(value: datetime) -> datetime:
    """Midnight UTC of `value`'s day."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def _signal_event_date(signal: dict) -> datetime | None:
    """When a signal's incident happened: its `startDate`, else its
    `publishedAt`, as midnight UTC of that day (day-granular, as `startDate` is)."""
    for key in ("startDate", "publishedAt"):
        value = signal.get(key)
        if not value:
            continue
        try:
            return _day(datetime.fromisoformat(str(value).replace("Z", "+00:00")))
        except ValueError:
            continue
    return None


def _open_by_event_date(events: list[dict], now: datetime | None = None) -> list[dict]:
    """The events still open: the latest event date among their newest
    REWRITE_MEMBERS signals is within ACTIVE_EVENTS_WINDOW_DAYS of today. An
    event whose signals give no date keeps the publication-based answer of
    `_get_active_events`."""
    cutoff = _day((now or datetime.now(UTC)) - timedelta(days=ACTIVE_EVENTS_WINDOW_DAYS))
    open_events = []
    for event in events:
        members = graphql.event_members(event["id"], first=REWRITE_MEMBERS)
        dates = [d for d in (_signal_event_date(m) for m in members) if d is not None]
        if not dates or max(dates) >= cutoff:
            open_events.append(event)
        else:
            logger.info(
                "[GROUPING] Event %s closed: latest event date %s is before %s",
                event["id"], max(dates).date(), cutoff.date(),
            )
    return open_events


def _most_recent(events: list[dict]) -> dict | None:
    def ts(e: dict) -> str:
        return e.get("lastSignalCreatedAt") or e.get("firstSignalCreatedAt") or ""

    return max(events, key=ts) if events else None


# The rewrite prompt (and grouping's severity max) reads at most this many
# live members, newest first.
REWRITE_MEMBERS = 50


def _rewrite_event(
    event_id: str,
    location_name: str | None,
    glide_code: str | None,
    *,
    raise_errors: bool = False,
) -> tuple[EventRewrite | None, list[dict]]:
    """Fetch an event's newest live members and ask Claude for a fresh
    title/description + severity/displacement fallbacks.

    Returns (rewrite, signals) — `signals` is the list we fetched so callers
    can also compute event severity without re-fetching. Either element may
    be empty/None on failure. ``raise_errors`` re-raises an LLM failure
    (recompute must retry rather than write a partial rewrite).
    """
    signals = graphql.event_members(event_id, first=REWRITE_MEMBERS)
    if not signals:
        return None, []

    level_3 = glide_level_3(glide_code)
    prompt = build_rewrite_prompt(
        location_name=location_name,
        event_type=prompt_event_type(level_3),
        # Newest members, listed oldest first.
        signals=list(reversed(signals)),
    )

    try:
        result = make_llm_provider("signal").complete_structured(
            system=REWRITE_SYSTEM, user=prompt, schema=EventRewrite
        )
        # An Arabic spelling the signals do not write never reaches the event.
        result.title = clean_event_title(result.title, signals, location_name)
        # One type is always written the same way, whatever word the model chose.
        result.title = apply_type_label(result.title, level_3)
        return result, signals
    except Exception as e:
        if raise_errors:
            raise
        logger.error(
            "[GROUPING] Rewrite failed for event %s: %s",
            event_id, e, exc_info=True,
        )
        return None, signals


def _aggregate_signal_event_fields(members: list[dict], *, absolute: bool = False) -> dict:
    """Roll the per-signal extracted fields up to the event (never touches
    startedAt / severity / text — those keep their own logic): the precision of
    the earliest start, the latest known end + its precision, the first stated
    magnitude + unit, and the de-duplicated union of conflict actors and country
    ids across the members.

    ``absolute=False`` (grouping): emit only fields a member supports — purely
    additive, never writes a null. ``absolute=True`` (recompute): ALSO emit the
    unsupported fields as explicit clears (null / []), so a recompute after a
    retraction (or with no members left) drops facts the withdrawn signal had
    rather than leaving them stale. Absolute clears rely on the clear-api write
    accepting null/[]."""
    out: dict = {}

    starts = [
        (m["startDate"], m.get("startDateAccuracy"))
        for m in members
        if m.get("startDate")
    ]
    start_acc = min(starts, key=lambda p: p[0])[1] if starts else None
    if start_acc is not None or absolute:
        out["startedAtAccuracy"] = start_acc

    ends = [
        (m["endDate"], m.get("endDateAccuracy")) for m in members if m.get("endDate")
    ]
    end_date, end_acc = max(ends, key=lambda p: p[0]) if ends else (None, None)
    if end_date is not None or absolute:
        out["endedAt"] = end_date
        out["endedAtAccuracy"] = end_acc

    magnitude: float | None = None
    magnitude_unit: str | None = None
    for m in members:
        if m.get("magnitude") is not None:
            magnitude = m["magnitude"]
            magnitude_unit = m.get("magnitudeUnit")
            break
    if magnitude is not None or absolute:
        out["magnitude"] = magnitude
        out["magnitudeUnit"] = magnitude_unit

    actors: list[str] = []
    for m in members:
        for a in m.get("actors") or []:
            if a not in actors:
                actors.append(a)
    if actors or absolute:
        out["actors"] = actors

    country_ids: list[str] = []
    for m in members:
        for c in m.get("countries") or []:
            cid = c.get("id")
            if cid and cid not in country_ids:
                country_ids.append(cid)
    if country_ids or absolute:
        out["countryIds"] = country_ids

    return out


def _rewrite_fields(
    members: list[dict],
    rewrite: EventRewrite | None,
    fallback_severity: int | None,
    *,
    absolute: bool = False,
) -> dict:
    """Event fields derived from ``members`` and an optional rewrite, shared by
    grouping and recompute. Severity/rank only when a severity resolves (the
    members' known severities, else the rewrite's, else ``fallback_severity``);
    text and displacement only from a successful rewrite, displacement only when
    it gives a figure (ADR-0010: unknown stays null). Never returns nulls."""
    claude = rewrite.severity if rewrite and rewrite.severity is not None else fallback_severity
    severity = _compute_event_severity(members, claude) if members else None
    out: dict = {}
    if severity is not None:
        out["severity"] = severity
        out["rank"] = severity / 5.0
    if rewrite:
        out["title"] = rewrite.title
        out["description"] = rewrite.description
        displaced = _resolve_population_displaced(rewrite.population_displaced)
        if displaced is not None:
            out["populationDisplaced"] = str(displaced)
    # Roll the per-signal extracted fields up to the event (end date + accuracy,
    # start accuracy, magnitude, actors, country ids). Additive for grouping;
    # absolute (clears unsupported fields) on recompute.
    out.update(_aggregate_signal_event_fields(members, absolute=absolute))
    return out


def group_signal(
    signal_id: str,
    signal_title: str | None,
    signal_description: str | None,
    signal_timestamp: str | None,
    classification: SignalClassification,
    created_signal: dict[str, Any],
    signal_actual_population_affected: int | None = None,
) -> dict | None:
    """District+type grouping. Returns the event dict (created or updated)
    or None on failure.

    `created_signal` is the full createSignal GraphQL result, used to:
      - pick the primary location (origin > general > destination)
      - walk up to admin-2 via ancestorIds
      - detect "signal already linked to an event" (from a prior retried run)
    """

    # ── 0. Short-circuit if the signal is already grouped ──────────────
    # When clear-api returns an existing signal via its idempotent
    # createSignal, the row may already be linked to an event from a
    # previous pipeline run (e.g. the first attempt succeeded at
    # create_event but crashed on the follow-up update_event). Without
    # this guard, a retried task would create a second event and link the
    # same signal to both.
    existing_events = created_signal.get("events") or []
    if existing_events:
        existing = existing_events[0]
        logger.info(
            "[GROUPING] Signal %s is already linked to event %s — "
            "returning existing; skipping classification + grouping.",
            signal_id, existing.get("id"),
        )
        return existing

    # ── 1. Reuse the classifier prediction ─────────────────────────────
    # classify_signal (Jev) already classified the same title + description
    # (upstream, for the relevance gate) and carried its full result on
    # `classification`. Reuse it instead of running a SECOND inference here — a
    # re-prediction could pick a different glide/level_2 than the one that
    # admitted the signal, and doubles the model cost per signal.
    glide_code: str | None = classification.disaster_types[0] if classification.disaster_types else None
    level_1: str | None = classification.type_level_1
    level_2: str | None = classification.type_level_2
    level_3: str | None = classification.type_level_3
    confidence: float = classification.relevance

    logger.info(
        "[GROUPING] Signal %s classified: l1=%s l2=%s l3=%s code=%s confidence=%.3f",
        signal_id, level_1, level_2, level_3, glide_code, confidence,
    )

    # level_2 is still read: the rewrite prompt and the bootstrap title name it.
    if not level_2 or not glide_code:
        logger.warning("[GROUPING] Classification has no usable type — grouping as 'other'")
        level_2 = level_2 or "other"
        glide_code = glide_code or "ot"

    # Recorded before the signal is attached, so a failure here fails grouping
    # (the drain retries) rather than leaving a member whose glide recompute
    # can't recover. Recompute reads it to resolve this signal's stats fallback.
    graphql.set_signal_glide_code(signal_id, glide_code)

    # ── 2. Resolve admin-2 district ────────────────────────────────────
    admin2_id = resolve_signal_admin2(created_signal)
    if not admin2_id:
        logger.warning(
            "[GROUPING] Signal %s: could not resolve an admin-2 district — creating isolated event",
            signal_id,
        )

    # ── 3. Lock on (admin2, level-3 code) to serialise cache-read-then-create ─
    # Two concurrent workers with signals in the same district+type would
    # otherwise both see no match and both call create_event. The lock gates
    # the critical section; the loser waits, re-reads the cache, and picks up
    # the new event created by the winner. The key is the glide code: one code
    # per level-3 type (see _event_matches).
    lock_key = f"group:v3:{admin2_id or 'none'}:{glide_code}"

    # ── Common metadata ────────────────────────────────────────────────
    now_iso = datetime.now(UTC).isoformat()
    ts = signal_timestamp or now_iso

    # The rewrite prompt's Location is the area the EVENT covers (the district
    # grouping keys on), not the place this one signal names. An event collects
    # signals from several towns of one district: with the signal's own place
    # as Location, the title named the whole event after the latest town.
    primary = None
    for key in ("originLocation", "generalLocation", "destinationLocation"):
        if created_signal.get(key):
            primary = created_signal[key]
            break
    location_name = _event_area_name(admin2_id, primary)

    # Resolve the per-signal stats once. Casualties priority:
    #   1. Source-shipped structured field (signal.casualties — ACLED's
    #      `fatalities`, or whatever the signal-builder already extracted).
    #   2. Text-extraction from title + description (covers GDACS and
    #      manual-signal paths whose builders don't run the regex).
    #   3. Per-event-type historical lookup (q75 fatalities for the level_3
    #      sub-type) via `_resolve_signal_stats` below.
    # The text-extraction tier closes the gap where GDACS / manual signals
    # used to skip straight to the historical default even when the title
    # plainly said "23 killed".
    actual_casualties = _resolve_actual_casualties(
        created_signal, signal_title, signal_description,
    )
    resolved_stats = _resolve_signal_stats(
        actual_casualties=actual_casualties,
        actual_population=signal_actual_population_affected,
        glide_code=glide_code,
    )

    if not admin2_id:
        return _match_and_act(
            signal_id=signal_id,
            signal_title=signal_title,
            signal_description=signal_description,
            classification=classification,
            admin2_id=None,
            level_2=level_2,
            glide_code=glide_code,
            ts=ts,
            location_name=location_name,
            primary=primary,
            resolved_stats=resolved_stats,
        )

    # The critical section runs create/update_event (up to 3×60s) + the rewrite
    # LLM call (90s × tenacity retries) — several minutes worst case. ttl_seconds
    # must exceed that or the lock expires mid-section and a concurrent worker
    # creates a duplicate event for the same (admin2, glide code) — the exact race the
    # lock prevents. 360s matches the per-signal lock TTL and the drain's step
    # budget. wait_seconds = 20 still lets a fast first worker finish + invalidate
    # the cache before the next re-reads it.
    with redis_lock(lock_key, ttl_seconds=360, wait_seconds=20) as acquired:
        if not acquired:
            logger.warning(
                "[GROUPING] Could not acquire %s within deadline — "
                "proceeding unlocked (duplicate event risk accepted).",
                lock_key,
            )
        return _match_and_act(
            signal_id=signal_id,
            signal_title=signal_title,
            signal_description=signal_description,
            classification=classification,
            admin2_id=admin2_id,
            level_2=level_2,
            glide_code=glide_code,
            ts=ts,
            location_name=location_name,
            primary=primary,
            resolved_stats=resolved_stats,
        )


def _match_and_act(
    *,
    signal_id: str,
    signal_title: str | None,
    signal_description: str | None,
    classification: SignalClassification,
    admin2_id: str | None,
    level_2: str,
    glide_code: str,
    ts: str,
    location_name: str | None,
    primary: dict | None,
    resolved_stats: dict,
) -> dict | None:
    """The race-prone section extracted so `group_signal` can wrap it in
    a lock. Reads the active-events cache, picks a match (or creates one),
    then applies the rewrite pass."""

    active = _get_active_events()
    matches: list[dict] = []
    if admin2_id:
        matches = [e for e in active if _event_matches(e, admin2_id, glide_code)]
        matches = _open_by_event_date(matches)

    # ── 4a. ADD to most recent matching event ──────────────────────────
    if matches:
        target = _most_recent(matches)
        if target is None:  # defensive; shouldn't hit given matches non-empty
            target = matches[0]
        target_id = target["id"]

        logger.info(
            "[GROUPING] Matched %d events; adding signal %s to most recent %s",
            len(matches), signal_id, target_id,
        )

        # First attach the signal so the rewrite sees the full set. Signals
        # arrive out of order (a backdated ACLED/IDMC record, a delayed
        # Dataminr item), so never move lastSignalCreatedAt back: it decides
        # whether the event stays in the active window and the alert window.
        # clear-api's updateEvent enforces this too.
        update_event(target_id, {
            "signalIds": [signal_id],
            "lastSignalCreatedAt": _later_iso(target.get("lastSignalCreatedAt"), ts),
        })

        # Now rewrite + derive severity + displacement across the full set.
        # No severity fallback: an absent key keeps the stored value (the
        # cached `target` may be stale); a failed rewrite keeps stored text.
        rewrite, signals = _rewrite_event(target_id, location_name, (target.get("types") or [glide_code])[0])
        final_update = _rewrite_fields(signals, rewrite, fallback_severity=None)
        # Subsequent-signal stats: add casualties to the running total, take
        # max() for populationAffected. Per-signal values prefer raw-extracted
        # actuals (ACLED fatalities, GDACS population, Dataminr regex) and
        # fall back to the per-event-type stats lookup keyed off the signal's
        # glide. Skipped entirely when neither source produced a value.
        final_update.update(_merge_event_stats(target, resolved_stats))
        # Onset: keep the EARLIEST across the event's signals — the new signal's
        # parsed onset, the LLM's (it saw the full set), and the event's current
        # startedAt. Only write when it moves the value earlier.
        #
        # `startedAtAccuracy` is deliberately NOT written here, which is why an
        # event can have an onset and a null accuracy (every one of the 48 in
        # clear #1732 did). The field means "precision of the per-signal
        # extracted date" and is owned by `_aggregate_signal_event_fields`,
        # which rolls up `signals.startDateAccuracy`. This onset comes from a
        # different estimator: a regex over the signal text (day-granular) OR
        # the LLM rewrite's `start_date`, which is a bare date with no stated
        # precision. Labelling it DAY would assert a precision we have not
        # measured and would overwrite a value the data-quality path owns.
        # Populating it honestly needs the rewrite to return a precision
        # alongside the date — `IntakeRecord.start_date_accuracy` already models
        # exactly that for the router path, so that is the shape to copy when
        # it is worth doing.
        new_onset = extract_event_start_from_text(
            signal_title, signal_description, classification.summary, reference_ts=ts,
        )
        # Anchored to this signal's collection time, so the plausibility window
        # is measured against the record rather than the moment of processing.
        onset = earliest_onset_iso(
            target.get("startedAt"),
            new_onset,
            rewrite.start_date if rewrite else None,
            reference_ts=ts,
        )
        stored_onset = target.get("startedAt")
        if onset is not None and onset != stored_onset:
            final_update["startedAt"] = onset
        elif onset is None and stored_onset:
            # Every candidate was implausible, the stored one included — so the
            # event is carrying an onset this code would now refuse to write.
            # Clear it rather than leave it: a rejected date is worse than an
            # unknown one, because clear-api's alert gate reads `startedAt` and
            # suppresses an event whose onset is older than the bound. A recent
            # event with an invented 424-day onset would never alert at all,
            # while a null onset falls back to signal recency, which is the
            # honest answer when we do not know (clear #1732).
            logger.info(
                "[GROUPING] Clearing event %s's implausible stored onset %s",
                target_id, stored_onset,
            )
            final_update["startedAt"] = None

        # Severity is the max over the members, but only the newest
        # REWRITE_MEMBERS were read. When the window is full, an older member may
        # be the most severe one: keep the stored severity if it is higher, so
        # the event does not lose it as newer, milder signals join. Recompute
        # reads every member and writes the exact value.
        stored_severity = target.get("severity")
        if (
            len(signals) >= REWRITE_MEMBERS
            and stored_severity is not None
            and final_update.get("severity") is not None
            and stored_severity > final_update["severity"]
        ):
            final_update["severity"] = stored_severity
            final_update["rank"] = stored_severity / 5.0
        updated = update_event(target_id, final_update) if final_update else target
        _invalidate_events_cache()
        return updated

    # ── 4b. CREATE new event ───────────────────────────────────────────
    logger.info(
        "[GROUPING] No match for signal %s (admin2=%s code=%s) — creating new event",
        signal_id, admin2_id, glide_code,
    )

    # Event end (validTo): left null — we don't invent an end date. A new event
    # has no known end, so validTo stays None ("ongoing / no known end") rather
    # than a fabricated start + ACTIVE_EVENTS_WINDOW_DAYS. (That window constant
    # is still used for active-event clustering below, not as an event end.)
    valid_to = None

    # Event-level location: the admin-2 district we clustered on IS the
    # event's location. Stored in `locationId` (generalLocation) — the
    # semantically correct slot for "the event is happening here". Falls
    # back to the signal's primary location when we couldn't resolve an
    # admin-2 (shouldn't happen for signals with coords, but safe for
    # text-only signals whose location is still unknown).
    event_location_id = admin2_id or (primary.get("id") if primary else None)

    # Bootstrap title/description from the signal; Claude will polish below.
    boot_title = _boot_title(glide_code, location_name)
    boot_desc = signal_description or classification.summary

    # First-signal stats: casualties + populationAffected come from the
    # already-resolved (actual-or-fallback) values for this signal. Either
    # may be None for non-conflict glides whose level_3 isn't in the lookup
    # AND whose source didn't ship a structured value — in which case we
    # leave the field unset.
    # Event onset (startedAt): the real-world start parsed from the signal text,
    # anchored to this signal's collection time so relative phrases resolve. The
    # LLM rewrite below is the fallback when the regex can't parse it.
    started_at = extract_event_start_from_text(
        signal_title, signal_description, classification.summary, reference_ts=ts,
    )

    event_input: dict = {
        "signalIds": [signal_id],
        "title": boot_title,
        "description": boot_desc,
        "validFrom": ts,
        "validTo": valid_to,
        "firstSignalCreatedAt": ts,
        "lastSignalCreatedAt": ts,
        # Multilabel: carry all of the founding signal's disaster types (primary
        # first); fall back to the resolved primary when the classifier returned none.
        "types": classification.disaster_types or [glide_code],
        "rank": 0.0,
        "locationId": event_location_id,
    }
    if started_at is not None:
        event_input["startedAt"] = started_at
    if resolved_stats["casualties"] is not None:
        event_input["casualties"] = resolved_stats["casualties"]
    if resolved_stats["population_affected"] is not None:
        event_input["populationAffected"] = str(resolved_stats["population_affected"])

    event = create_event(event_input)
    _invalidate_events_cache()

    # Polish title/description + derive severity + displacement across the
    # event's full signal set (here, just the one we linked).
    rewrite, signals = _rewrite_event(event["id"], location_name, glide_code)
    final_update = _rewrite_fields(signals, rewrite, fallback_severity=None)

    # casualties + populationAffected were already set at create_event() time
    # from this first signal's glide-derived stats. They're maintained via
    # _merge_event_stats() in the update branch as more signals attach.
    # Onset fallback: if the regex couldn't parse a start date, take the LLM's
    # (it saw the full signal text). Keep the earliest of the two either way.
    onset = earliest_onset_iso(
        started_at, rewrite.start_date if rewrite else None, reference_ts=ts
    )
    if onset is not None and onset != started_at:
        final_update["startedAt"] = onset

    if final_update:
        update_event(event["id"], final_update)
        event.update({
            "title": final_update.get("title", event.get("title")),
            "description": final_update.get("description", event.get("description")),
        })
        _invalidate_events_cache()

    return event



# ── Recompute (signal revised or retracted after grouping) ──────────────────


def members_hash(members: list[dict]) -> str:
    """Fingerprint of what the rewrite prompt sees: the newest
    ``REWRITE_MEMBERS`` live members (newest first, as clear-api returns them)
    with their revisions, since a revision keeps the signal id."""
    keys = sorted(f"{m['id']}:{m.get('revision', 0)}" for m in members[:REWRITE_MEMBERS])
    return hashlib.sha256("\n".join(keys).encode()).hexdigest()[:16]


def _primary_location_name(event: dict) -> str | None:
    for key in ("originLocation", "generalLocation", "destinationLocation"):
        loc = event.get(key)
        if loc and loc.get("name"):
            # A country is never named: every reader works on one country.
            return None if loc.get("level") == COUNTRY_LEVEL else loc["name"]
    return None


def _boot_title(glide_code: str, location_name: str | None) -> str:
    """A new event's title until the rewrite gives one, in the same shape:
    "<event type> in <Location>", or the type alone with no Location."""
    label = type_label(glide_level_3(glide_code)) or (code_to_level2_map().get(glide_code) or "other").capitalize()
    return f"{label} in {location_name}" if location_name else label


class EventRewriteFailed(Exception):
    """The LLM rewrite failed after ``recompute_event`` wrote the deterministic
    aggregates: the event changed, but the recompute must still be retried."""


def recompute_event(
    event_id: str,
    member_text: Callable[[dict], tuple[str | None, str | None]],
    on_rewrite: Callable[[], None] = lambda: None,
) -> bool:
    """Rebuild an event's aggregates from its live members (idempotent, absolute);
    ``member_text`` gives each member's (title, description) as grouping saw it.
    The LLM rewrite runs only when its newest members changed (``rewriteMembersHash``);
    ``on_rewrite`` is called as it starts, so callers can charge failed calls too.
    On LLM failure, deterministic fields are still written, text and hash kept,
    and ``EventRewriteFailed`` raised for retry. Raises ``ClearApiStaleMembers``, writing
    nothing, when the members changed after they were read. Returns True when
    the rewrite ran."""
    members = graphql.event_members(event_id, with_glide=True)
    state = graphql.get_event_recompute_state(event_id) or {}

    # Each member's stats fallback uses the glide grouping recorded for it, so
    # unchanged members resolve exactly as grouping did. Members without one
    # (grouped before it was recorded, or linked by hand) fall back to the
    # event's stored type. Never re-classify: grouping's classifier (Jev) is an
    # LLM, so re-running it would cost calls and could disagree.
    event_glide = (state.get("types") or [None])[0]
    casualties: list[int] = []
    populations: list[int] = []
    for member in members:
        title, description = member_text(member)
        resolved = _resolve_signal_stats(
            actual_casualties=_resolve_actual_casualties(member, title, description),
            actual_population=extract_population_affected_from_text(
                title, description, member.get("description"),
            ),
            glide_code=member.get("glideCode") or event_glide,
        )
        if resolved["casualties"] is not None:
            casualties.append(resolved["casualties"])
        if resolved["population_affected"] is not None:
            populations.append(resolved["population_affected"])

    live_hash = members_hash(members)

    rewrite = None
    rewrite_error: Exception | None = None
    if members and live_hash != state.get("rewriteMembersHash"):
        types = state.get("types") or []
        on_rewrite()
        try:
            rewrite, _ = _rewrite_event(
                event_id, _primary_location_name(state), types[0] if types else None, raise_errors=True,
            )
        except Exception as e:  # noqa: BLE001 — re-raised after the deterministic write
            rewrite_error = e

    # Absolute write: severity/rank are cleared explicitly when none resolves
    # (rank is required by setEventAggregates).
    aggregates: dict = {
        "casualties": sum(casualties) if casualties else None,
        "populationAffected": str(max(populations)) if populations else None,
        "severity": None,
        "rank": 0.0,
        **_rewrite_fields(members, rewrite, state.get("severity"), absolute=True),
    }
    if rewrite or not members:
        aggregates["rewriteMembersHash"] = live_hash
    if (rewrite or not members) and "populationDisplaced" not in aggregates:
        # Absolute write: the live members give no figure, so it is unknown (ADR-0010),
        # not the figure a retracted member may have supplied.
        aggregates["populationDisplaced"] = None

    try:
        graphql.set_event_aggregates(event_id, aggregates, members)
    finally:
        # Grouping's _merge_event_stats reads cached totals; a stale entry
        # would re-add a retracted member's contribution.
        _invalidate_events_cache()

    if rewrite_error is not None:
        raise EventRewriteFailed(event_id) from rewrite_error
    return rewrite is not None
