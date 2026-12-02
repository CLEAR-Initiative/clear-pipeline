"""Source connectors — one per data source, the ONLY per-source code.

**Add a data source = add a connector here** and register it in ``CONNECTORS``.
The factory (``factory.py``) turns each connector into its Dagster defs; nothing
else is source-specific.

The pipeline is **stage-based**, not source-vertical: per-source **ingest** feeds
one shared set of drain stages (classify → group → alert → translate, see
``stages.py``) that process signals from every source. A connector declares two
capability flags:

  ┌────────────┬─────────┬─────────┬───────────────────────────────────────────┐
  │ source     │ polled  │ drained │ role                                        │
  ├────────────┼─────────┼─────────┼───────────────────────────────────────────┤
  │ dataminr   │  True   │  True   │ ingest asset + poll sensor; feeds stages    │
  │ acled      │  True   │  True   │ ingest asset + poll sensor; feeds stages    │
  │ gdacs      │  True   │  True   │ ingest asset + poll sensor; feeds stages    │
  │ darfur24   │  True   │  True   │ ingest asset + poll sensor; feeds stages    │
  │ idmc       │  False  │  True   │ downloaded by gx; drain reads its S3 file   │
  │ sudan_wit.†│  False  │  True   │ downloaded by gx; drain reads its S3 file   │
  │ inso       │  False  │  True   │ downloaded by gx; drain reads its S3 file   │
  │ iom_dtm_f.‡│  False  │  True   │ downloaded by gx; drain reads its S3 file   │
  │ trusted *  │  False  │  True   │ no ingest — analyst-created; feeds stages   │
  │ sudan-war-x│  False  │  True   │ no ingest — pushed to API; feeds stages     │
  └────────────┴─────────┴─────────┴───────────────────────────────────────────┘
  * one ``ManualConnector`` per analyst-created source — ``field_officer`` /
    ``partner`` / ``government`` (``MANUAL_TRUSTED_SOURCE_NAMES``), the only
    sources clear-api's ``createManualSignal`` accepts. A fourth, ``manual``
    (``MANUAL_SOURCE_NAME``), was registered here until clear #1567 and was
    dead: no row, no signal, and rejected by that mutation.
  † ``sudan_witness`` (``SudanWitnessConnector``).
  ‡ ``iom_dtm_flash_alerts`` (``IOMDTMFlashAlertsConnector``).

- **polled** — polled by this pipeline: an ingest asset + poll sensor write lake
  blobs and ``createSignal(status=NEW, rawS3Key=…)``. ``False`` = created in
  clear-api elsewhere: analysts (the trusted names above), an external poller (``sudan-war-x``,
  ``POST /api/x/ingest``) or gx (``idmc``, ``sudan_witness``,
  ``iom_dtm_flash_alerts``, ``inso``). The drain projects from the blob
  (``parse`` → ``project``) when the row has a ``rawS3Key``, else ``record=None``.
- **drained** — its NEW signals are processed by the classify/group stage
  (see ``DRAINED_SOURCES``). Every source is drained.

Connectors reuse the consolidated ``clear_pipeline.providers`` modules
(dataminr, acled, gdacs, darfur24, signal, …) so every source shares one
implementation.
"""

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
    """Canonical, source-agnostic projection of one signal.

    The generic drain (classify → group → escalate) reads ONLY this view plus
    the clear-api ``created`` signal row — never a source-specific model. Each
    connector's ``project(record, created)`` is the single place that knows how
    to pull these fields out of its own payload (Dataminr ``headline`` /
    ``estimatedEventLocation``, ACLED ``location`` / ``lat``, or — for manual —
    the clear-api row itself, with ``record=None``).
    """

    external_id: str                      # dedup key + per-signal Redis lock
    title: str                            # raw headline — classify/group title
    timestamp: str                        # ISO-8601 publication time
    description: str | None = None        # short summary
    #: Uncut source text for location resolution, when the source shortens
    #: ``description`` for display (darfur24 keeps 500 chars). None = use
    #: ``description``. Classification and grouping keep reading ``description``.
    full_text: str | None = None
    location_name: str | None = None
    url: str | None = None
    lat: float | None = None
    lng: float | None = None
    probability_radius_km: float | None = None
    # Extra free-text the v1 (Claude) classifier gets as context. Empty for
    # sources whose payload has no richer body than title/description.
    raw_context: str = "(no additional context)"


@dataclass(frozen=True)
class PollResult:
    """What one poll read, for a source that polls several upstreams per window.

    Carried back WITH the records rather than stored anywhere, because
    ``gdacs_ingest`` runs may overlap: the poll sensor deliberately lets a new run
    start alongside a STARTED one (see ``poll_sensor._WAITING_STATUSES``). Shared
    completion state would let an older run's result answer a newer run's
    question, and the newer run would advance its watermark past a window nobody
    read — the bug this whole mechanism exists to prevent (clear #1683).
    """

    records: list[Any]
    #: False when some of the poll's upstream requests failed, so the records are
    #: only part of the window and the watermark must not move past it.
    complete: bool = True
    #: What went unread, for the held-watermark log line.
    detail: str = ""
    #: The lower bound this poll actually used. Only needed when the source had no
    #: watermark yet and the provider derived the bound from ``now``: an incomplete
    #: first poll pins it, so the retry doesn't recompute a later one and slide
    #: past the oldest slice of the backfill window.
    window_start: datetime | None = None


def as_poll_result(raw: "list[Any] | PollResult") -> PollResult:
    """Normalise a connector's ``poll`` return. A plain list read its whole
    window: a single-request poll either returns records or raises."""
    return raw if isinstance(raw, PollResult) else PollResult(records=raw)


@runtime_checkable
class SignalSource(Protocol):
    """Base contract every connector satisfies (drain side)."""

    #: DataSource name in clear-api. Doubles as the S3 lake prefix
    #: (``raw/<source>/…``) and the ``pendingSignals(source=…)`` drain filter.
    source: str
    #: Polled by this pipeline (→ ingest asset + poll sensor). False = the signal
    #: is created in clear-api by something else (analyst, push feed, gx).
    polled: bool
    #: Its NEW signals are processed by the classify/group stage. All current sources drained.
    drained: bool
    #: For a polled source: poll cadence (min). For a drain-only source: how often
    #: the drain sensor checks clear-api for pending signals. Editable live via the
    #: sensor cursor in the Dagster UI.
    poll_interval_minutes: int

    def project(self, record: Any, created: dict) -> SignalView:
        """Project a record (+ its clear-api row) into the canonical
        :class:`SignalView` the generic drain consumes. ``record`` is the parsed
        lake blob for a polled source, or ``None`` for a non-polled source (project
        from ``created`` alone). The ONLY per-source field-extraction code."""
        ...


@runtime_checkable
class LocatingSource(SignalSource, Protocol):
    """A connector whose signals can arrive with no location (a push feed whose
    sender sends none). The drain calls ``locate`` before grouping a signal that
    has no origin/general/destination location, so it pins to a district and
    groups instead of landing as a lone, location-less event."""

    def locate(self, view: SignalView, *, plan: bool = False) -> Placement:
        """Resolve the signal to a :class:`Placement` (location, how it was
        placed, geocode misses). ``plan=True`` resolves without writing — a
        point it would create comes back as ``Placement.planned_landmark``."""
        ...


@runtime_checkable
class PollSource(SignalSource, Protocol):
    """A connector that polls an external API and lands raw blobs in the lake."""

    def poll(self, since: datetime | None) -> "list[Any] | PollResult":
        """Fetch source records published since ``since`` (None = initial lookback).

        A plain list means the whole window was read. A source that fans one poll
        out into several upstream requests (GDACS: one per country) returns a
        :class:`PollResult` instead, so a half-successful poll can say so."""
        ...

    def external_id(self, record: Any) -> str:
        """Stable upstream id — the raw-blob filename + dedup key."""
        ...

    def published_at(self, record: Any) -> str:
        """ISO-8601 publication timestamp — drives the lake's date partition."""
        ...

    def raw_bytes(self, record: Any) -> bytes:
        """The record serialised for the bronze lake blob."""
        ...

    def api_source_id(self) -> str:
        """Resolve this source's clear-api ``DataSource`` id (cached upstream)."""
        ...

    def to_signal_input(self, record: Any, api_source_id: str) -> dict:
        """Normalise the record into a clear-api ``createSignal`` input dict.
        ``rawS3Key`` is added by the ingest asset after the blob lands."""
        ...

    def last_synced(self) -> datetime | None:
        """Read the poll watermark (None = resume / initial lookback)."""
        ...

    def set_watermark(self, ts: datetime) -> None:
        """Advance the poll watermark. Called by the ingest asset AFTER a clean
        batch (all records persisted) — never inside ``poll`` — so a partial
        failure can't strand un-created records behind an advanced watermark."""
        ...

    def post_create(self, record: Any) -> None:
        """Per-record hook after ``createSignal`` succeeds — marks the record seen
        in the source's dedup set so a failed persistence leaves it re-pollable.
        A source with no seen-set returns None. Marking a record seen anywhere
        EARLIER than here voids the watermark's retry guarantee: the re-poll
        skips the record and the next clean poll advances past it (clear #1821)."""
        ...

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        """Adapt an already-built ``to_signal_input`` payload into an
        ``updateSignalContent`` input dict for a per-record content revision, or
        ``None`` if this source never revises records in place. Takes
        ``input_data`` as-is (not rebuilt from ``record``) so create and update
        always agree and no enrichment (geoparser/L4 promotion) runs twice.
        ``created`` is ``createSignal``'s result, providing the target id.
        No-op for every source except IDMC."""
        ...

    def parse(self, raw: bytes) -> Any:
        """Inverse of ``raw_bytes``: rebuild the record from a lake blob."""
        ...


def _first_location_name(created: dict) -> str | None:
    """Best resolved location name off a clear-api signal row (origin > general
    > destination) — the same priority the grouping layer uses."""
    for key in ("originLocation", "generalLocation", "destinationLocation"):
        loc = created.get(key)
        if loc and loc.get("name"):
            return loc["name"]
    return None


# ──────────────────────────────────────────────────────────────────────────────
# Dataminr — real-time alert feed (polled + drained)
# ──────────────────────────────────────────────────────────────────────────────
class DataminrConnector:
    source = settings.dataminr_source_name  # consistent with the drain's dispatch key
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
        dataminr.mark_seen(record.alertId)  # only after createSignal confirmed

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        return None  # Dataminr signals are never revised in place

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
            # The prose description (subHeadline text), not the headline.
            description=created.get("description") or created.get("title"),
            location_name=loc.name if loc else None,
            url=record.publicPost.href if record.publicPost else None,
            lat=lat,
            lng=lng,
            probability_radius_km=radius,
            raw_context=_dataminr_raw_context(record),
        )


def _dataminr_raw_context(signal: dataminr.DataminrSignal) -> str:
    """Extra free-text context for the v1 (Claude) classifier. Verbatim from the
    the classifier"""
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


# ──────────────────────────────────────────────────────────────────────────────
# ACLED — armed-conflict events (polled + drained)
# ──────────────────────────────────────────────────────────────────────────────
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
        acled.mark_seen(record["acled_id"])  # only after createSignal confirmed

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        return None  # ACLED signals are never revised in place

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


# ──────────────────────────────────────────────────────────────────────────────
# GDACS — global disaster alerts (polled + drained)
# ──────────────────────────────────────────────────────────────────────────────
class GDACSConnector:
    source = settings.gdacs_source_name
    polled = True
    drained = True
    poll_interval_minutes = settings.gdacs_poll_interval_minutes

    def poll(self, since: datetime | None) -> PollResult:
        # One request per configured country, so a poll can half-succeed.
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
        gdacs.mark_seen(record["gdacs_id"])  # only after createSignal confirmed

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        return None  # GDACS signals are never revised in place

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


# ──────────────────────────────────────────────────────────────────────────────
# darfur24 — Sudanese news RSS (polled, NOT drained — Phase-0 tracer)
# ──────────────────────────────────────────────────────────────────────────────
class Darfur24Connector:
    source = settings.darfur24_source_name
    polled = True
    drained = True  # news signals flow through the same classify → group → alert stages
    poll_interval_minutes = settings.darfur24_poll_interval_minutes

    def poll(self, since: datetime | None) -> list[Any]:
        return darfur24.fetch_darfur24_articles()  # RSS has no time window

    def external_id(self, record: Any) -> str:
        return record["darfur24_id"]

    def published_at(self, record: Any) -> str:
        return record.get("published_at") or ""

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record).encode("utf-8")

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.darfur24_source_name)

    def to_signal_input(self, record: Any, api_source_id: str) -> dict:
        # No location at creation: the drain's ``locate`` places the article
        # from its text before grouping and falls back to the country itself,
        # so a darfur24 signal never ends up location-less (expo-385).
        return darfur24.build_darfur24_signal_input(record, api_source_id, None)

    def locate(self, view: SignalView, *, plan: bool = False) -> Placement:
        """Every article on this feed is about Sudan, but carries no
        coordinates: resolve the most specific state or district Claude can
        match in the text, geocode the place it names to a point inside that
        area, else Sudan itself. Until 31 Oct 2026 every darfur24 signal was
        pinned to the country at creation, so none could join an event
        (grouping keys on district)."""
        # Errors propagate: a locations outage defers the article (the drain), where
        # a country pin, or none, would lose its district for good.
        return locate_from_text(
            view.title,
            # The uncut article: a district named only after the first 500
            # characters would otherwise be missed.
            view.full_text or view.description,
            settings.darfur24_default_country,
            country_code=settings.darfur24_country_code or None,
            plan=plan,
        )

    def last_synced(self) -> datetime | None:
        return darfur24.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        darfur24.set_last_synced(ts)  # informational only — RSS has no time window

    def post_create(self, record: Any) -> None:
        # Mark seen ONLY after createSignal confirmed the signal (expo-383).
        darfur24.mark_seen(record["darfur24_id"])

    def to_content_update_input(self, input_data: dict, created: dict) -> dict | None:
        return None  # darfur24 signals are never revised in place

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


# ──────────────────────────────────────────────────────────────────────────────
# IDMC IDU — internal displacement updates (downloaded by gx, drained from S3)
# ──────────────────────────────────────────────────────────────────────────────
class IDMCConnector:
    """Downloaded only by ``gx_pipeline``, which writes the lake blob and creates
    the signal. No ingest asset here: the drain projects the blob gx wrote, so
    ``parse``/``project`` must match the record format gx writes."""

    source = settings.idmc_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes  # shared drain sensor

    def parse(self, raw: bytes) -> dict:
        return json.loads(raw)

    def project(self, record: dict | None, created: dict) -> SignalView:
        if record is None:  # gx always records rawS3Key; a row without one is an anomaly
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


# ──────────────────────────────────────────────────────────────────────────────
# Sudan Witness — CIR's verified open-source evidence (downloaded by gx, drained)
# ──────────────────────────────────────────────────────────────────────────────
class SudanWitnessConnector:
    """Downloaded only by ``gx_pipeline`` (``SudanWitnessGXSource``), like IDMC.

    Drained like any source: the district + type heuristic runs as-is, though
    rows arrive weeks after their event date (cross-matching with current events
    accepted). ``project`` reads the gx blob."""

    source = settings.sudan_witness_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes  # shared drain sensor

    def parse(self, raw: bytes) -> dict:
        return json.loads(raw)

    def project(self, record: dict | None, created: dict) -> SignalView:
        if record is None:  # gx always records rawS3Key; a row without one is an anomaly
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


# ──────────────────────────────────────────────────────────────────────────────
# INSO — security newsletters (downloaded by gx, drained)
# ──────────────────────────────────────────────────────────────────────────────
class InsoConnector:
    """Downloaded only by ``gx_pipeline`` (``InsoGXSource``). One email holds
    several incidents, each its own signal, all pointing at the same raw
    ``.eml``: ``project`` takes the incident's fields from the clear-api row
    gx created, and only the report from the blob. gx sends only the country,
    so the drain locates each incident from its title and description."""

    _countries: list[dict] | None = None  # L0 locations, fetched once per process

    source = settings.inso_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes  # shared drain sensor

    def parse(self, raw: bytes) -> inso.InsoReport:
        return inso.parse(raw)

    def project(self, record: inso.InsoReport | None, created: dict) -> SignalView:
        if record is None:  # gx always records rawS3Key; a row without one is an anomaly
            raise ValueError(f"inso signal {created['id']} has no rawS3Key")
        return SignalView(
            external_id=created.get("externalId") or created["id"],
            title=created.get("title") or "",
            timestamp=created.get("publishedAt") or record.published_at,
            description=created.get("description"),
            # The header's country, as written: ``locate`` matches it to an L0.
            location_name=record.country_raw,
            url=created.get("url"),
        )

    def locate(self, view: SignalView, *, plan: bool = False) -> Placement:
        """Most specific state/district in the report's country, geocoded to a
        point when the country has an ISO2, else the country itself. Reads the
        incident's own title and description (written by extraction), not the
        report: one email spans several places."""
        if not view.location_name:
            return Placement(None, PlacedBy.NONE)
        if self._countries is None:
            try:
                self._countries = get_locations_by_level(0)
            except (GraphQLErrors, ClearApiError, httpx.HTTPError) as exc:
                raise LocationsUnavailableError(f"countries for inso: {exc}") from exc
        country = inso.match_country(view.location_name, self._countries)
        if country is None:  # gx quarantines an unknown country, so only a renamed L0 lands here
            logger.warning("[inso] country %r matches no L0 location", view.location_name)
            return Placement(None, PlacedBy.NONE)
        # Errors propagate: a locations outage defers the incident (the drain), where
        # a country pin, or none, would lose its district for good.
        return locate_from_text(
            view.title, view.description, country.name, country_code=country.iso2, plan=plan,
        )


# ──────────────────────────────────────────────────────────────────────────────
# IOM DTM Flash Alerts — Sudan displacement bulletins (downloaded by gx, drained)
# ──────────────────────────────────────────────────────────────────────────────
class IOMDTMFlashAlertsConnector:
    """Downloaded only by gx (``IOMDTMFlashAlertsGXSource``), which sends only the country,
    so the drain locates the bulletin from its title and summary."""

    source = settings.iom_dtm_flash_alerts_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes  # shared drain sensor

    def parse(self, raw: bytes) -> dict:
        return json.loads(raw)

    def project(self, record: dict | None, created: dict) -> SignalView:
        if record is None:  # gx always records rawS3Key; a row without one is an anomaly
            raise ValueError(f"{self.source} signal {created['id']} has no rawS3Key")
        # `record` is the pristine S3 blob — re-derive decoded fields + external_id.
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
        """Most specific state/district in the bulletin's country, geocoded to a point if it has an ISO2,
        else the country itself. Pinned to the displacement's origin: the summary also lists where people went."""
        if not view.location_name:
            return Placement(None, PlacedBy.NONE)
        # Errors propagate: a locations outage defers the bulletin (the drain), where
        # a country pin, or none, would lose its district for good.
        return locate_from_text(
            view.title,
            view.description,
            view.location_name,
            country_code=settings.iom_dtm_flash_alerts_country_codes.get(view.location_name),
            plan=plan,
        )


# ──────────────────────────────────────────────────────────────────────────────
# Manual — analyst-created signals (NOT polled, drained)
# ──────────────────────────────────────────────────────────────────────────────
class ManualConnector:
    """No external API: analysts create signals directly in clear-api
    (``createManualSignal``). There is no ingest asset and no lake blob — the
    drain reads NEW manual signals and ``project`` builds the view from the
    signal row itself.

    One instance per analyst-created source name (see ``_manual_source_names``):
    clear-api files them under ``field_officer`` / ``partner`` / ``government``,
    and each needs its own registry entry so the drain dispatches it here."""

    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes

    def __init__(self, source: str) -> None:
        self.source = source

    def project(self, record: Any, created: dict) -> SignalView:
        # record is None — everything comes from the clear-api signal row.
        return SignalView(
            external_id=created["id"],
            title=created.get("title") or "",
            timestamp=created.get("publishedAt") or "",
            description=created.get("description"),
            location_name=_first_location_name(created),
        )


# ──────────────────────────────────────────────────────────────────────────────
# sudan-war-x — X posts pushed to clear-api (NOT polled, drained)
# ──────────────────────────────────────────────────────────────────────────────
class SudanWarXConnector:
    """No external API on our side: an external poller POSTs X posts to
    clear-api's ``POST /api/x/ingest``, which writes ``source=sudan-war-x``
    signals directly (``externalId`` ``x:{post id}``, ``title`` = truncated post
    text, ``description`` = full post text, ``publishedAt``; ``url``, author and
    metrics stay on the row / in ``rawData``). Exactly like ``manual``: no ingest asset,
    no lake blob — the drain reads NEW rows and ``project`` builds the view from
    the signal row itself.

    One connector per push feed (clear-api ADR 0005 keys DataSource rows per
    feed, not per platform); a second X watchlist needs its own registry entry.
    """

    source = settings.sudan_war_x_source_name
    polled = False
    drained = True
    poll_interval_minutes = settings.manual_poll_interval_minutes  # shared drain sensor

    def locate(self, view: SignalView, *, plan: bool = False) -> Placement:
        """Every post on this feed is about Sudan, but the poller sends no
        location: resolve the most specific Sudanese state/district Claude can
        match in the (mostly Arabic) text, geocode the place it names down to
        a point inside that area, else Sudan itself."""
        return locate_from_text(
            view.title,
            view.description,
            settings.sudan_war_x_default_country,
            country_code=settings.sudan_war_x_country_code or None,
            plan=plan,
        )

    def project(self, record: Any, created: dict) -> SignalView:
        # record is None — everything comes from the clear-api signal row.
        return SignalView(
            external_id=created["id"],
            title=created.get("title") or "",
            timestamp=created.get("publishedAt") or "",
            description=created.get("description"),
            location_name=_first_location_name(created),
        )


def _manual_source_names() -> list[str]:
    """clear-api's trusted sources (``MANUAL_TRUSTED_SOURCE_NAMES``), in order,
    trimmed, without blanks or duplicates — the setting is hand-edited per
    environment, so a stray comma or a repeated name must not register a
    connector for ``""`` or claim a source twice (``_index_by_source`` raises on
    a duplicate)."""
    names = settings.manual_trusted_source_names.split(",")
    return list(dict.fromkeys(n.strip() for n in names if n.strip()))


#: The connector registry — the factory builds every source's ingest defs from
#: this, and the shared drain stages dispatch per-signal projection through
#: CONNECTORS_BY_SOURCE.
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
    """Map source name → connector, refusing a name two connectors claim. A
    manual name configured to match a polled source (e.g. ``dataminr``) would
    otherwise silently replace that source's connector and skip its blob
    projection."""
    by_source: dict[str, SignalSource] = {}
    for c in connectors:
        if c.source in by_source:
            raise ValueError(
                f"Two connectors claim source {c.source!r} — check "
                "MANUAL_TRUSTED_SOURCE_NAMES"
            )
        by_source[c.source] = c
    return by_source


#: source name → connector, so the shared classify/group stage can rehydrate +
#: project a signal from ANY source (dispatch on ``created["source"]["name"]``).
CONNECTORS_BY_SOURCE: dict[str, SignalSource] = _index_by_source(CONNECTORS)

#: Sources whose NEW signals the classify/group stage should process. All current
#: sources are drained; an ingest-only source (drained=False) would be excluded.
DRAINED_SOURCES: frozenset[str] = frozenset(c.source for c in CONNECTORS if c.drained)
