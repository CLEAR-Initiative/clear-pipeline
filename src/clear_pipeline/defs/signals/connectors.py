from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

import httpx

from clear_pipeline.providers import (
    acled,
    darfur24,
    dataminr,
    gdacs,
    inso,
    iom_dtm_flash_alerts,
)
from clear_pipeline.providers.clear_api import (
    ClearApiError,
    GraphQLErrors,
    get_locations_by_level,
    get_source_id_by_name,
)
from clear_pipeline.defs.signals.placement import locate_from_text
from clear_pipeline.providers.location import (
    LocationsUnavailableError,
    PlacedBy,
    Placement,
)
from clear_pipeline.providers.signal import build_signal_input
from clear_pipeline.signals.config import settings

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SignalView:
    external_id: str
    title: str
    timestamp: str
    description: str | None = None
    full_text: str | None = None
    location_name: str | None = None
    url: str | None = None
    lat: float | None = None
    lng: float | None = None
    probability_radius_km: float | None = None
    raw_context: str = "(no additional context)"


@dataclass(frozen=True)
class PollResult:
    records: list[Any]
    complete: bool = True
    detail: str = ""
    window_start: datetime | None = None


def as_poll_result(raw: "list[Any] | PollResult") -> PollResult:
    return raw if isinstance(raw, PollResult) else PollResult(records=raw)


@runtime_checkable
class SignalSource(Protocol):
    source: str
    polled: bool
    drained: bool
    poll_interval_minutes: int

    def project(self, record: Any, created: dict) -> SignalView:
        ...


@runtime_checkable
class LocatingSource(SignalSource, Protocol):
    def locate(self, view: SignalView, *, plan: bool = False) -> Placement:
        ...


@runtime_checkable
class PollSource(SignalSource, Protocol):
    def poll(self, since: datetime | None) -> "list[Any] | PollResult":
        ...

    def external_id(self, record: Any) -> str:
        ...

    def published_at(self, record: Any) -> str:
        ...

    def raw_bytes(self, record: Any) -> bytes:
        ...

    def api_source_id(self) -> str:
        ...

    def to_signal_input(self, record: Any, api_source_id: str) -> dict:
        ...

    def last_synced(self) -> datetime | None:
        ...

    def set_watermark(self, ts: datetime) -> None:
        ...

    def post_create(self, record: Any) -> None:
        ...

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        ...

    def parse(self, raw: bytes) -> Any:
        ...


def _first_location_name(created: dict) -> str | None:
    for key in ("originLocation", "generalLocation", "destinationLocation"):
        loc = created.get(key)
        if loc and loc.get("name"):
            return loc["name"]
    return None


class DataminrConnector:
    source = settings.dataminr_source_name
    polled = True
    drained = True
    poll_interval_minutes = settings.dataminr_poll_interval_minutes

    def poll(self, since: datetime | None) -> list[Any]:
        return dataminr.fetch_signals(since=since)

    def external_id(self, record: Any) -> str:
        return record.alertId

    def published_at(self, record: Any) -> str:
        return record.alertTimestamp

    def raw_bytes(self, record: Any) -> bytes:
        return record.model_dump_json().encode("utf-8")

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.dataminr_source_name)

    def to_signal_input(self, record: Any, api_source_id: str) -> dict:
        return build_signal_input(record, api_source_id)

    def last_synced(self) -> datetime | None:
        return dataminr.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        dataminr.set_last_synced(ts)

    def post_create(self, record: Any) -> None:
        dataminr.mark_seen(record.alertId)

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        return None

    def parse(self, raw: bytes) -> dataminr.DataminrSignal:
        return dataminr.DataminrSignal.model_validate_json(raw)

    def project(self, record: dataminr.DataminrSignal, created: dict) -> SignalView:
        loc = record.estimatedEventLocation
        lat = lng = radius = None
        if loc and loc.coordinates and len(loc.coordinates) >= 2:
            lat, lng = loc.coordinates[0], loc.coordinates[1]
        if loc and loc.probabilityRadius is not None:
            radius = loc.probabilityRadius
        return SignalView(
            external_id=record.alertId,
            title=record.headline,
            timestamp=record.alertTimestamp,
            description=created.get("description") or created.get("title"),
            location_name=loc.name if loc else None,
            url=record.publicPost.href if record.publicPost else None,
            lat=lat,
            lng=lng,
            probability_radius_km=radius,
            raw_context=_dataminr_raw_context(record),
        )


def _dataminr_raw_context(signal: dataminr.DataminrSignal) -> str:
    parts: list[str] = []
    if signal.publicPost and signal.publicPost.text:
        parts.append(f"Post text: {signal.publicPost.text}")
    if signal.publicPost and signal.publicPost.translatedText:
        parts.append(f"Translated: {signal.publicPost.translatedText}")
    if signal.eventCorroboration and signal.eventCorroboration.summary:
        for s in signal.eventCorroboration.summary:
            if s.content:
                parts.append(f"Corroboration: {s.content}")
    return "\n".join(parts) if parts else "(no additional context)"


class ACLEDConnector:
    source = settings.acled_source_name
    polled = True
    drained = True
    poll_interval_minutes = settings.acled_poll_interval_minutes

    def poll(self, since: datetime | None) -> list[Any]:
        return acled.fetch_acled_events(since=since)

    def external_id(self, record: Any) -> str:
        return record["acled_id"]

    def published_at(self, record: Any) -> str:
        return record.get("event_date") or ""

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record).encode("utf-8")

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.acled_source_name)

    def to_signal_input(self, record: Any, api_source_id: str) -> dict:
        return acled.build_acled_signal_input(record, api_source_id)

    def last_synced(self) -> datetime | None:
        return acled.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        acled.set_last_synced(ts)

    def post_create(self, record: Any) -> None:
        acled.mark_seen(record["acled_id"])

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        return None

    def parse(self, raw: bytes) -> dict:
        return json.loads(raw)

    def project(self, record: dict, created: dict) -> SignalView:
        return SignalView(
            external_id=record["acled_id"],
            title=record["title"],
            timestamp=created.get("publishedAt") or record.get("event_date") or "",
            description=record.get("description"),
            location_name=record.get("location") or _first_location_name(created),
            url=record.get("source_url"),
            lat=record.get("lat"),
            lng=record.get("lng"),
        )


class GDACSConnector:
    source = settings.gdacs_source_name
    polled = True
    drained = True
    poll_interval_minutes = settings.gdacs_poll_interval_minutes

    def poll(self, since: datetime | None) -> PollResult:
        events, unread, window_start = gdacs.fetch_gdacs_events(since=since)
        return PollResult(
            records=events,
            complete=not unread,
            detail=f"countries not read: {', '.join(unread)}",
            window_start=window_start,
        )

    def external_id(self, record: Any) -> str:
        return record["gdacs_id"]

    def published_at(self, record: Any) -> str:
        return record.get("from_date") or ""

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record).encode("utf-8")

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.gdacs_source_name)

    def to_signal_input(self, record: Any, api_source_id: str) -> dict:
        return gdacs.build_gdacs_signal_input(record, api_source_id)

    def last_synced(self) -> datetime | None:
        return gdacs.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        gdacs.set_last_synced(ts)

    def post_create(self, record: Any) -> None:
        gdacs.mark_seen(record["gdacs_id"])

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        return None

    def parse(self, raw: bytes) -> dict:
        return json.loads(raw)

    def project(self, record: dict, created: dict) -> SignalView:
        return SignalView(
            external_id=record["gdacs_id"],
            title=record["title"],
            timestamp=created.get("publishedAt") or record.get("from_date") or "",
            description=record.get("description"),
            location_name=record.get("country") or _first_location_name(created),
            url=record.get("url"),
            lat=record.get("lat"),
            lng=record.get("lng"),
        )


class Darfur24Connector:
    source = settings.darfur24_source_name
    # C-1296 cutover: GX polls Darfur24 now (Darfur24GXSource.poll_interval_minutes),
    # so legacy polling is off. Kept in CONNECTORS as a non-polling, drained
    # connector (mirrors SudanWitnessConnector) so the classify_group drain still
    # groups the GX signals into clear-api events (GX event push is stubbed), with
    # `.locate` as a fallback if a signal reaches the drain unplaced.
    polled = False
    drained = True
    poll_interval_minutes = settings.darfur24_poll_interval_minutes

    def poll(self, since: datetime | None) -> list[Any]:
        return darfur24.fetch_darfur24_articles()

    def external_id(self, record: Any) -> str:
        return record["darfur24_id"]

    def published_at(self, record: Any) -> str:
        return record.get("published_at") or ""

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record).encode("utf-8")

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.darfur24_source_name)

    def to_signal_input(self, record: Any, api_source_id: str) -> dict:
        return darfur24.build_darfur24_signal_input(record, api_source_id, None)

    def locate(self, view: SignalView, *, plan: bool = False) -> Placement:
        return locate_from_text(
            view.title,
            view.full_text or view.description,
            settings.darfur24_default_country,
            country_code=settings.darfur24_country_code or None,
            plan=plan,
        )

    def last_synced(self) -> datetime | None:
        return darfur24.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        darfur24.set_last_synced(ts)

    def post_create(self, record: Any) -> None:
        darfur24.mark_seen(record["darfur24_id"])

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        return None

    def parse(self, raw: bytes) -> dict:
        return json.loads(raw)

    def project(self, record: dict, created: dict) -> SignalView:
        return SignalView(
            external_id=record["darfur24_id"],
            title=record["title"],
            timestamp=created.get("publishedAt") or record.get("published_at") or "",
            description=record.get("description"),
            full_text=darfur24.article_text(record),
            location_name=_first_location_name(created),
            url=record.get("url"),
        )


class IDMCConnector:
    source = settings.idmc_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes

    def parse(self, raw: bytes) -> dict:
        return json.loads(raw)

    def project(self, record: dict | None, created: dict) -> SignalView:
        if record is None:
            raise ValueError(f"idmc signal {created['id']} has no rawS3Key")
        return SignalView(
            external_id=record["idu_id"],
            title=record["title"],
            timestamp=created.get("publishedAt") or record.get("created_at") or "",
            description=record.get("description"),
            location_name=record.get("locations_name") or _first_location_name(created),
            url=record.get("source_url"),
            lat=record.get("lat"),
            lng=record.get("lng"),
        )


class SudanWitnessConnector:
    source = settings.sudan_witness_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes

    def parse(self, raw: bytes) -> dict:
        return json.loads(raw)

    def project(self, record: dict | None, created: dict) -> SignalView:
        if record is None:
            raise ValueError(f"sudan_witness signal {created['id']} has no rawS3Key")
        attributes = record["raw"]["attributes"]
        return SignalView(
            external_id=record["suw_id"],
            title=created.get("title") or attributes.get("C_Brief_Description") or "",
            timestamp=created.get("publishedAt") or record.get("published_at") or "",
            description=created.get("description"),
            location_name=attributes.get("D_City") or _first_location_name(created),
            url=created.get("url"),
            lat=attributes.get("D_Latitude"),
            lng=attributes.get("D_Longitude"),
        )


class InsoConnector:
    _countries: list[dict] | None = None

    source = settings.inso_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes

    def parse(self, raw: bytes) -> inso.InsoReport:
        return inso.parse(raw)

    def project(self, record: inso.InsoReport | None, created: dict) -> SignalView:
        if record is None:
            raise ValueError(f"inso signal {created['id']} has no rawS3Key")
        return SignalView(
            external_id=created.get("externalId") or created["id"],
            title=created.get("title") or "",
            timestamp=created.get("publishedAt") or record.published_at,
            description=created.get("description"),
            location_name=record.country_raw,
            url=created.get("url"),
        )

    def locate(self, view: SignalView, *, plan: bool = False) -> Placement:
        if not view.location_name:
            return Placement(None, PlacedBy.NONE)
        if self._countries is None:
            try:
                self._countries = get_locations_by_level(0)
            except (GraphQLErrors, ClearApiError, httpx.HTTPError) as exc:
                raise LocationsUnavailableError(f"countries for inso: {exc}") from exc
        country = inso.match_country(view.location_name, self._countries)
        if country is None:
            logger.warning("[inso] country %r matches no L0 location", view.location_name)
            return Placement(None, PlacedBy.NONE)
        return locate_from_text(
            view.title, view.description, country.name, country_code=country.iso2, plan=plan,
        )


class IOMDTMFlashAlertsConnector:
    source = settings.iom_dtm_flash_alerts_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes

    def parse(self, raw: bytes) -> dict:
        return json.loads(raw)

    def project(self, record: dict | None, created: dict) -> SignalView:
        if record is None:
            raise ValueError(f"{self.source} signal {created['id']} has no rawS3Key")
        parsed = iom_dtm_flash_alerts.parse_record(record) or record
        return SignalView(
            external_id=parsed.get("external_id") or created.get("externalId") or created["id"],
            title=parsed.get("title") or "",
            timestamp=created.get("publishedAt")
            or parsed.get("field_published_date")
            or "",
            description=parsed.get("field_summary"),
            location_name=parsed.get("field_country1") or _first_location_name(created),
            url=parsed.get("field_report_file"),
        )

    def locate(self, view: SignalView, *, plan: bool = False) -> Placement:
        if not view.location_name:
            return Placement(None, PlacedBy.NONE)
        return locate_from_text(
            view.title,
            view.description,
            view.location_name,
            country_code=settings.iom_dtm_flash_alerts_country_codes.get(view.location_name),
            plan=plan,
        )


class ManualConnector:
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes

    def __init__(self, source: str) -> None:
        self.source = source

    def project(self, record: Any, created: dict) -> SignalView:
        return SignalView(
            external_id=created["id"],
            title=created.get("title") or "",
            timestamp=created.get("publishedAt") or "",
            description=created.get("description"),
            location_name=_first_location_name(created),
        )


class SudanWarXConnector:
    source = settings.sudan_war_x_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes

    def locate(self, view: SignalView, *, plan: bool = False) -> Placement:
        return locate_from_text(
            view.title,
            view.description,
            settings.sudan_war_x_default_country,
            country_code=settings.sudan_war_x_country_code or None,
            plan=plan,
        )

    def project(self, record: Any, created: dict) -> SignalView:
        return SignalView(
            external_id=created["id"],
            title=created.get("title") or "",
            timestamp=created.get("publishedAt") or "",
            description=created.get("description"),
            location_name=_first_location_name(created),
        )


def _manual_source_names() -> list[str]:
    names = settings.manual_trusted_source_names.split(",")
    return list(dict.fromkeys(n.strip() for n in names if n.strip()))


CONNECTORS: list[SignalSource] = [
    DataminrConnector(),
    ACLEDConnector(),
    GDACSConnector(),
    Darfur24Connector(),
    IDMCConnector(),
    SudanWitnessConnector(),
    IOMDTMFlashAlertsConnector(),
    InsoConnector(),
    *(ManualConnector(name) for name in _manual_source_names()),
    SudanWarXConnector(),
]


def _index_by_source(connectors: list[SignalSource]) -> dict[str, SignalSource]:
    by_source: dict[str, SignalSource] = {}
    for c in connectors:
        if c.source in by_source:
            raise ValueError(
                f"Two connectors claim source {c.source!r} — check "
                "MANUAL_TRUSTED_SOURCE_NAMES"
            )
        by_source[c.source] = c
    return by_source


CONNECTORS_BY_SOURCE: dict[str, SignalSource] = _index_by_source(CONNECTORS)

DRAINED_SOURCES: frozenset[str] = frozenset(c.source for c in CONNECTORS if c.drained)


# --- Drain dispatch for gx/router document signals -------------------------
# ReliefWeb (C-1661) signals carry the report PUBLISHER as their source name
# (OCHA, IOM DTM, …), resolved per report for attribution — never a fixed
# "reliefweb" row — so they are never found in CONNECTORS_BY_SOURCE and the drain
# used to reject them as `unknown_source` (→ FAILED). Dispatch them by their
# externalId mint instead. The gx pipeline already resolves their location
# (`_geo`), so this is NOT a LocatingSource; the drain only needs `project()` for
# classification + event grouping.
_RELIEFWEB_EXTERNAL_PREFIX = "reliefweb:"  # == reliefweb.ID_PREFIX (kb_sources/reliefweb.py); kept local so the drain import path stays free of the KB stack


class ReliefWebDrainConnector:
    source = "reliefweb"
    polled = False
    drained = True
    poll_interval_minutes = 0

    def parse(self, raw: bytes) -> None:
        # project() reads only `created`; defined so the drain's rawS3Key path
        # can't AttributeError if such a signal ever carries a blob key.
        return None

    def project(self, record: Any, created: dict) -> SignalView:
        return SignalView(
            external_id=created.get("externalId") or "",
            title=created.get("title") or "",
            timestamp=created.get("publishedAt") or created.get("collectedAt") or "",
            description=created.get("description"),
            full_text=created.get("description"),
            location_name=_first_location_name(created),
            url=created.get("url"),
        )


RELIEFWEB_DRAIN_CONNECTOR = ReliefWebDrainConnector()


def connector_for(created: dict) -> "SignalSource | None":
    """The drain connector that owns a created signal, or None if it doesn't.

    Polled sources dispatch by ``source.name``; gx/router document signals —
    whose source name is a dynamic publisher — dispatch by their externalId mint.
    """
    source_name = (created.get("source") or {}).get("name") or ""
    connector = CONNECTORS_BY_SOURCE.get(source_name)
    if connector is not None and source_name in DRAINED_SOURCES:
        return connector
    if (created.get("externalId") or "").startswith(_RELIEFWEB_EXTERNAL_PREFIX):
        return RELIEFWEB_DRAIN_CONNECTOR
    return None
