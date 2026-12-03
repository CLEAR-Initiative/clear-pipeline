"""Shared, source-agnostic drain stages — the horizontal pipeline.

Per-source ingest (factory.py) all feeds ONE set of stage assets that process
signals from every source through a chain of durable clear-api queues:

    [signals NEW] ─► classify_group ─► [events pending alert] ─► alert
                          │
                          ├─► enqueue_translation(event) ──┐
                          └─► enqueue_translation(location)─┴─► [translationQueue] ─► translate

Each stage is one Dagster asset that drains its queue and is eager on the
previous stage; classify_group is eager on every ``raw_<source>`` ingest (and a
sensor also ticks it so analyst-created ``manual`` signals — which materialise no
ingest asset — get processed). Per-signal projection is dispatched by source via
``CONNECTORS_BY_SOURCE``, so one stage handles every source uniformly.

There is a single grouping algorithm (local classifier → district+type grouping →
LLM rewrite). Alerts are decided at the EVENT level: the alert stage escalates
events surfaced by ``eventsPendingAlert`` (severity-gated), with no LLM assess gate.

No ``from __future__ import annotations`` — Dagster inspects the ``context``
annotation on assets.
"""

import contextvars
import logging

import dagster as dg
import redis
from botocore.exceptions import ClientError

from clear_pipeline.defs.run_limits import max_runtime_tags
from clear_pipeline.defs.signals import lake
from clear_pipeline.defs.signals.connectors import (
    CONNECTORS,
    CONNECTORS_BY_SOURCE,
    DRAINED_SOURCES,
    LocatingSource,
    SignalView,
)
from clear_pipeline.defs.signals.placement import PlacedBy, place_drained_signal
from clear_pipeline.defs.signals.poll_sensor import build_poll_sensor
from clear_pipeline.providers.alert import escalate_to_alert
from clear_pipeline.providers.jev import JevError
from clear_pipeline.providers.llm import LLMUnavailableError
from clear_pipeline.providers.location import (
    GeocodeMiss,
    LocationsUnavailableError,
)
from clear_pipeline.providers.signal_classifier import (
    classifier_stats_snapshot,
    classify_signal,
    reset_classifier_stats,
)
from clear_pipeline.providers.clear_api import (
    ClearApiError,
    ClearApiStaleMembers,
    enqueue_translation,
    events_pending_alert,
    flush_alert_emails,
    get_crisis_canonical,
    get_event_canonical,
    get_analysis_canonical,
    get_ground_message_canonical,
    get_location_canonical,
    get_situation_canonical,
    dagster_run_id,
    mark_signals_processed,
    pipeline_run,
    RUN_KIND_LIVE,
    RUN_KIND_REPLAY,
    mark_translated,
    pending_recomputes,
    pending_signals,
    pending_translations,
    file_signal_location_challenge_from_pipeline,
    get_signal_location,
    record_unresolved_place_name,
    set_signal_other_sites,
    sync_event_cards,
    refused_writes_snapshot,
    reset_refused_writes,
    update_signal_location,
    update_signal_severity,
)
from clear_pipeline.providers.event import EventRewriteFailed, group_signal, recompute_event
from clear_pipeline.providers.event_extraction import extract_event
from clear_pipeline.providers.redis_lock import redis_lock
from clear_pipeline.providers.signal import extract_population_affected_from_text
from clear_pipeline.providers.translate import (
    LOCKED,
    RETRY,
    TRANSLATED,
    configured_target_locales,
    translate_and_upsert,
)
from clear_pipeline.signals.config import settings

_redis = redis.from_url(settings.redis_url)
logger = logging.getLogger(__name__)

_SIGNAL_LOCK_TTL_SECONDS = 360
_MAX_BATCHES = 50
_BATCH_SIZE = 200
# Bound per-signal retries so a transient failure (S3 blip, clear-api 5xx) is
# retried instead of dropped, but a persistently-bad signal still leaves the queue.
_MAX_SIGNAL_ATTEMPTS = 5
# Fresh re-reads of an event whose members moved during its recompute.
_STALE_RETRIES = 2
_ALERT_MIN_SEVERITY = 4  # events at/above this with no alert surface in eventsPendingAlert

_EAGER = dg.AutomationCondition.eager()
# classify_group re-runs whenever ANY polled source ingests.
_INGEST_DEPS = [f"raw_{c.source}" for c in CONNECTORS if c.polled]


# ══════════════════════════════════════════════════════════════════════════════
# Stage 1 — classify + group (source-agnostic)
# ══════════════════════════════════════════════════════════════════════════════

def project_signal(created: dict):
    """Rehydrate + project a NEW signal via its source connector.
    Reads the lake blob whenever the row has a ``rawS3Key``; otherwise a
    non-polled source projects from the row (``record=None``).
    Returns ``(connector, SignalView)`` on success, or a *permanent-skip reason*
    string that the caller marks out of the queue (never leaves it NEW forever):
      - ``"unknown_source"`` — source not in the drained registry
      - ``"no_blob"``        — polled signal with no rawS3Key (legacy Celery row)
    """
    source_name = (created.get("source") or {}).get("name")
    connector = CONNECTORS_BY_SOURCE.get(source_name or "")
    if connector is None or source_name not in DRAINED_SOURCES:
        return "unknown_source"
    key = created.get("rawS3Key")
    if key:
        s3 = lake.s3_client()
        body = s3.get_object(Bucket=settings.s3_bucket, Key=key)["Body"].read()
        record = connector.parse(body)
    elif connector.polled:
        return "no_blob"
    else:
        record = None  # manual / push feed — project from the row
    return connector, connector.project(record, created)


def _event_location_id(created: dict) -> str | None:
    """The signal's resolved location id (origin > general > destination) — the
    location the event is pinned to, for location translation enqueue."""
    for key in ("originLocation", "generalLocation", "destinationLocation"):
        loc = created.get(key)
        if loc and loc.get("id"):
            return loc["id"]
    return None


def _needs_locating(created: dict) -> bool:
    """True iff the drain would call the LLM to place this signal and must hold
    it while the LLM is down (``_locate_if_unplaced``). A signal of the one
    flow with source coordinates drains at them, and a country-only alert at
    its country, instead (D-0263)."""
    connector = CONNECTORS_BY_SOURCE.get((created.get("source") or {}).get("name") or "")
    return isinstance(connector, LocatingSource) and not _event_location_id(created)


# Drained sources whose signals never need the locator, so they drain while it's down.
_SOURCES_NEVER_LOCATING: tuple[str, ...] = tuple(sorted(
    name for name in DRAINED_SOURCES if not isinstance(CONNECTORS_BY_SOURCE.get(name), LocatingSource)
))


def _pending(source: str | None) -> list[dict]:
    """NEW signals, oldest-first: from every source, or from ``source`` only."""
    if source is None:
        return pending_signals(first=_BATCH_SIZE)
    return pending_signals(first=_BATCH_SIZE, source=source)


def _record_geocode_misses(signal_id: str, misses: list[GeocodeMiss]) -> bool:
    """Send each place name the locator could not geocode to clear-api's
    unresolved place-name queue, where a person can resolve it. Best-effort: a
    clear-api error or timeout is logged and never fails the signal's drain.
    clear-api counts a signal once per row, so a re-drained signal is safe.

    Returns True when a name was resolved already: clear-api applies its
    alias as it records the miss, so the signal may have moved."""
    resolved = False
    for miss in misses:
        try:
            row = record_unresolved_place_name(
                signal_id=signal_id,
                name=miss.name,
                name_ar=miss.name_ar,
                country_code=miss.country_code,
                area_location_id=miss.area_id,
                reason=miss.reason,
            )
            resolved = resolved or (row or {}).get("status") == "RESOLVED"
        except Exception as exc:  # noqa: BLE001 — a side note; the drain carries on
            logger.warning(
                "[classify_group] signal %s: could not record unresolved place name %r: %s",
                signal_id, miss.name, exc,
            )
    return resolved


def _place_in_flow(view: SignalView, created: dict) -> dict:
    """The one geocoding flow (V6) for a signal with source coordinates in a
    country of ``placement_flow_country_codes``: ``place_signal`` selects the
    location, and the drain writes it before grouping. Returns the row with
    ``generalLocation`` as clear-api saved it. Every other signal passes
    through untouched (the setting empty: the drain as before)."""
    placement = place_drained_signal(created, view.title, view.full_text or view.description,
                                     source_name=view.location_name)
    if placement is None:
        return created
    current = (created.get("generalLocation") or {}).get("id")
    general_location = created.get("generalLocation")
    if placement.location_id and placement.placed_by is not PlacedBy.SOURCE_KEPT and placement.location_id != current:
        # The primary location first: grouping keys on it. A failure here
        # propagates, and the signal stays NEW for the next drain.
        updated = update_signal_location(created["id"], placement.location_id)
        general_location = updated.get("generalLocation") or general_location
        logger.info("[classify_group] signal %s: placed → %s (%s)", created["id"],
                    (general_location or {}).get("name") or placement.location_id, placement.placed_by.value)
    # Then the other sites: the set replaces what an earlier run stored.
    # Best-effort: the primary location is what grouping needs.
    sites = [{"locationId": site.location_id, "name": site.name}
             for site in placement.other_sites if site.location_id]
    try:
        set_signal_other_sites(signal_id=created["id"], sites=sites)
    except Exception as exc:  # noqa: BLE001 — a side note; the drain carries on
        logger.warning("[classify_group] signal %s: could not store its other sites: %s", created["id"], exc)
    # Then each name no lookup placed, for Inbox -> Places, from every source.
    # Best-effort. clear-api applies an alias a person already made as it
    # records the name, so the signal may have moved: read where it is.
    if _record_geocode_misses(created["id"], list(placement.misses)):
        try:
            general_location = get_signal_location(created["id"]) or general_location
        except Exception as exc:  # noqa: BLE001 — keep the saved location; grouping still works
            logger.warning("[classify_group] signal %s: could not re-read its location: %s", created["id"], exc)
    # Last: the text names a place in another state, so the signal stayed at
    # its source point and a person decides (D-0283). Best-effort.
    if placement.challenge is not None:
        try:
            file_signal_location_challenge_from_pipeline(
                signal_id=created["id"], proposed_lat=placement.challenge.lat,
                proposed_lng=placement.challenge.lng, proposed_name=placement.challenge.name,
                note=f"The text names {placement.challenge.name}, in another state than the source's point.",
            )
        except Exception as exc:  # noqa: BLE001 — a side note; the drain carries on
            logger.warning("[classify_group] signal %s: could not file a Location challenge: %s", created["id"], exc)
    return {**created, "generalLocation": general_location}


def _locate_if_unplaced(connector, view: SignalView, created: dict) -> dict:
    """For a connector that can locate its own signals (``LocatingSource`` —
    push feeds that arrive with no location), resolve and persist a location
    before grouping, and return the row with ``generalLocation`` filled in so
    ``group_signal`` keys the event on the right district. Rows that already
    have a location, and every other source, pass through untouched.

    A clear-api failure while persisting propagates: the drain's per-signal
    retry leaves the signal NEW rather than grouping it location-less."""
    if _event_location_id(created) or not isinstance(connector, LocatingSource):
        return created
    # The locator carries its geocode misses on the Placement — no ambient
    # collector to open (C-1636).
    placement = connector.locate(view)
    if not placement.location_id:
        _record_geocode_misses(created["id"], placement.misses)
        logger.info("[classify_group] signal %s: no location resolved", created["id"])
        return created
    updated = update_signal_location(created["id"], placement.location_id)
    if placement.other_sites:
        # The one flow (place_signal) found other places in the text.
        try:
            set_signal_other_sites(signal_id=created["id"], sites=[
                {"locationId": site.location_id, "name": site.name}
                for site in placement.other_sites if site.location_id])
        except Exception as exc:  # noqa: BLE001 — a side note; the drain carries on
            logger.warning("[classify_group] signal %s: could not store its other sites: %s", created["id"], exc)
    if updated.get("locationCorrectedAt"):
        # A person decided this Signal's location (clear-api ADR-0024): clear-api
        # kept it, and the drain groups on the kept location below.
        logger.info("[classify_group] signal %s: location kept (a person decided it)", created["id"])
    # After the location is saved: when the name was resolved in the meantime,
    # clear-api moves the signal from its saved location to the alias location
    # as it records the miss. A failed save leaves the signal NEW, and the
    # next drain locates it and records the miss again.
    general_location = updated.get("generalLocation")
    if _record_geocode_misses(created["id"], placement.misses):
        # The signal may now be at the alias location: group on where it is,
        # not on the location saved a moment ago.
        try:
            general_location = get_signal_location(created["id"]) or general_location
        except Exception as exc:  # noqa: BLE001 — keep the saved location; grouping still works
            logger.warning(
                "[classify_group] signal %s: could not re-read its location after a late alias: %s",
                created["id"], exc,
            )
    logger.info(
        "[classify_group] signal %s: located → %s",
        created["id"], (general_location or {}).get("name") or placement.location_id,
    )
    return {**created, "generalLocation": general_location}


def _enqueue_translations(entity_type: str, entity_id: str) -> None:
    """Enqueue an entity for (re)translation at every configured target locale.
    Idempotent per (entity, locale); the translate stage's staleness check skips
    unchanged fields, so enqueuing on every group is safe. Never fails the drain."""
    for locale in configured_target_locales():
        try:
            enqueue_translation(entity_type, entity_id, locale)
        except Exception:  # noqa: BLE001 — enqueue must never fail grouping, but log the loss
            logger.warning(
                "[classify_group] enqueue_translation failed for %s %s (%s) — translation skipped",
                entity_type, entity_id, locale, exc_info=True,
            )


# Retries for the drain-time severity write (see _apply_llm_severity_at_drain).
_DRAIN_SEVERITY_WRITE_ATTEMPTS = 3


# Sources with no ingest builder in this pipeline (manual / trusted / sudan-war-x)
# are created directly in clear-api, so their severity is set here at drain time
# using the SAME unified extractor the builders use. GDACS keeps its alert-level
# map and is never overwritten.
def _drain_time_severity_sources() -> frozenset[str]:
    names = [settings.sudan_war_x_source_name]
    names.extend(
        n.strip()
        for n in settings.manual_trusted_source_names.split(",")
        if n.strip()
    )
    return frozenset(names)


def _apply_llm_severity_at_drain(view: SignalView, created: dict) -> dict:
    """For drain-only sources, set the signal severity via the unified LLM
    extractor (same one the ingest builders use). Returns ``created`` updated
    in-memory (and persisted via updateSignalSeverity) so grouping sees it.

    Only severity is persisted here — the full structured field set comes from
    the ingest builders for pipeline sources; drain-only sources getting the
    full set is a follow-up (needs a dedicated update mutation)."""
    source_name = (created.get("source") or {}).get("name") or ""
    if source_name == settings.gdacs_source_name:
        return created
    if source_name not in _drain_time_severity_sources():
        return created

    extracted = extract_event(
        title=view.title,
        description=view.description,
        country=view.location_name,
        log_tag=f"drain:{source_name}:{created.get('id')}",
    )
    if extracted is None or extracted.severity is None:
        return created

    # Persist the severity, retrying a few times: the event-severity aggregation
    # re-fetches members from clear-api and reads their STORED scores, so an
    # unsaved score would be lost there even though it stays in-memory for the
    # relevance classifier below. Retry rides out a transient clear-api blip.
    last_err: Exception | None = None
    for _attempt in range(_DRAIN_SEVERITY_WRITE_ATTEMPTS):
        try:
            updated = update_signal_severity(created["id"], extracted.severity)
        except Exception as err:  # noqa: BLE001 — grouping can still proceed
            last_err = err
            continue
        if updated.get("severityCorrectedAt"):
            # A person decided this severity (clear-api ADR-0024): clear-api kept
            # it and the call succeeded. Group with the kept value; no retry.
            logger.info(
                "[classify_group] signal %s: severity %s kept (a person decided it); model said %s",
                created.get("id"), updated.get("severity"), extracted.severity,
            )
            return {**created, "severity": updated.get("severity")}
        return {**created, "severity": updated.get("severity", extracted.severity)}
    logger.warning(
        "[classify_group] signal %s: updateSignalSeverity failed after %d attempts — "
        "severity %s kept in-memory for classification only (not persisted)",
        created.get("id"),
        _DRAIN_SEVERITY_WRITE_ATTEMPTS,
        extracted.severity,
        exc_info=last_err,
    )
    return {**created, "severity": extracted.severity}


# Jev relevance of each signal the current drain batch classified (#1612):
# `_group` records it before the threshold, the drain loop reads it into the
# signal's mark item. None outside a drain (a direct `_group` call records nothing).
_batch_relevances: contextvars.ContextVar[dict[str, float] | None] = contextvars.ContextVar(
    "classify_group_batch_relevances", default=None,
)


def _group(view: SignalView, created: dict) -> dict | None:
    """Classify + group one signal into an event (create or add-to-existing).
    Returns the event dict, or None when below the relevance threshold.

    Classification goes through `classify_signal` (Jev only — raises JevError on a
    Jev/OpenRouter failure, which the caller turns into a requeue); the event
    reuses this result downstream (see providers/event.py). The relevance is
    recorded for the drain's batch before the threshold, so a signal below it
    keeps its score too (#1612); the drain stores it with the signal's mark."""
    created = _apply_llm_severity_at_drain(view, created)
    classification = classify_signal(view.title, view.description, created.get("severity"))
    relevances = _batch_relevances.get()
    if relevances is not None:
        relevances[created["id"]] = classification.relevance
    if classification.relevance < settings.relevance_threshold:
        return None

    actual_pop = extract_population_affected_from_text(
        view.title, view.description, created.get("description"),
    )
    return group_signal(
        signal_id=created["id"],
        signal_title=view.title,
        # The real prose description — NOT the title. `view.description` is what the
        # relevance classifier above saw, so grouping stays consistent with it.
        signal_description=view.description,
        signal_timestamp=view.timestamp,
        classification=classification,
        created_signal=created,
        signal_actual_population_affected=actual_pop,
    )


# Per-signal drain outcomes. A signal must NOT sit at NEW forever, or — since
# pendingSignals is oldest-first with no offset — a batch of permanently-stuck
# rows at the queue head stalls everything behind it (acute at cutover, when every
# legacy Celery row lacks rawS3Key). So only genuinely-transient outcomes leave a
# signal NEW; permanent ones are marked terminal and leave the queue.
_PROCESSED = "processed"        # classified + grouped → mark PROCESSED
_REQUEUE = "requeue"           # transient (lock contention) → leave NEW, retry next run
_DROP_DONE = "drop_done"       # legacy no-blob row (already processed by Celery) → mark PROCESSED
_DROP_FAILED = "drop_failed"   # unknown/undrained source → mark FAILED (anomaly)


def _process_one_signal(created: dict, touched_events: set[str]) -> str:
    projected = project_signal(created)
    if isinstance(projected, str):
        # Permanent skip — mark it out of the queue so it can't poison the head.
        return _DROP_DONE if projected == "no_blob" else _DROP_FAILED
    connector, view = projected
    lock_key = f"signal:{connector.source}:{view.external_id}"
    with redis_lock(lock_key, ttl_seconds=_SIGNAL_LOCK_TTL_SECONDS, wait_seconds=0) as acquired:
        if not acquired:
            return _REQUEUE  # a peer holds it (or is processing it) — leave NEW
        created = _place_in_flow(view, created)
        created = _locate_if_unplaced(connector, view, created)
        try:
            event = _group(view, created)
        except JevError as exc:
            # No local fallback anymore: a Jev/OpenRouter failure is an
            # infrastructure outage, not a bad signal. Leave it NEW (requeue) so
            # the next drain retries once Jev recovers — never drop or
            # misclassify it, and don't charge it against the poison-pill attempts
            # counter (which would mark a perfectly good signal FAILED during an
            # outage).
            logger.warning(
                "[classify_group] signal %s: Jev classify failed (%s) — leaving NEW for retry",
                created["id"], exc,
            )
            return _REQUEUE
        if event:
            _enqueue_translations("event", event["id"])
            # Record the event as touched so the incident-tier KB card is
            # refreshed once per changed event at the end of the drain
            # (ADR-0006), not once per grouped signal.
            touched_events.add(event["id"])
            loc_id = _event_location_id(created)
            if loc_id:
                _enqueue_translations("location", loc_id)
        return _PROCESSED


_DRAIN_LOCK_TTL_SECONDS = 3600  # generous; a normal drain finishes in seconds


def _drain_signals(context) -> dg.MaterializeResult:
    """Drain NEW signals from ALL sources under a single-flight lock.

    classify_group is triggered by BOTH eager automation (4 ingest assets) and the
    interval sensor, so runs would otherwise overlap whenever a drain takes longer
    than the sensor interval. Overlapping drains, combined with batch-level status
    marking, let a second run re-group a signal off a stale ``pending_signals``
    snapshot (double-counted casualties). A global drain lock makes runs serial;
    a skipped run is harmless — the holder drains the whole queue, and the next
    trigger re-runs. The per-signal lock + group_signal's "already linked"
    short-circuit remain the backstop for the rare TTL-expiry case."""
    with redis_lock("classify_group:drain", ttl_seconds=_DRAIN_LOCK_TTL_SECONDS, wait_seconds=0) as acquired:
        if not acquired:
            context.log.info("[classify_group] another drain holds the lock — skipping this run")
            return dg.MaterializeResult(metadata={"skipped_concurrent": True})
        # clear-api logs where this run placed each signal (clear-api ADR-0020).
        with pipeline_run(RUN_KIND_LIVE, run_id=dagster_run_id(context)):
            # Each batch of the locked drain sets its own dict; reset after.
            relevances_token = _batch_relevances.set(None)
            try:
                return _drain_signals_locked(context)
            finally:
                _batch_relevances.reset(relevances_token)


# Chunk the sync so a cutover/backfill (touched_events in the hundreds–thousands)
# doesn't send one giant GraphQL call that blows the 60s _execute timeout and
# loses EVERY card all-or-nothing (reviewer E5). ~100 events/embeds per call
# stays well under the timeout and gives partial progress across chunks.
_SYNC_CHUNK_SIZE = 100


def _sync_event_cards(context, touched_events: set[str]) -> None:
    """Best-effort refresh of the incident-tier KB cards for every event this
    drain created or revised (ADR-0006). One embed per changed event, chunked so
    a large backfill makes partial progress. Never fails the drain — grouping
    already succeeded; a KB-card blip just means the incident tier is briefly
    stale, corrected on the next touch."""
    if not touched_events:
        return
    ids = list(touched_events)
    synced = skipped = 0
    for start in range(0, len(ids), _SYNC_CHUNK_SIZE):
        chunk = ids[start:start + _SYNC_CHUNK_SIZE]
        try:
            result = sync_event_cards(chunk)
            synced += result.get("synced", 0)
            skipped += result.get("skipped", 0)
        except Exception:  # noqa: BLE001 — a chunk failure must not fail the drain or later chunks
            context.log.exception(
                "[classify_group] event-card sync failed for a chunk of %d — those cards stale until next touch",
                len(chunk),
            )
    context.log.info(
        "[classify_group] synced %d event cards (%d skipped) across %d chunk(s)",
        synced, skipped, (len(ids) + _SYNC_CHUNK_SIZE - 1) // _SYNC_CHUNK_SIZE,
    )


def _item(created: dict, relevance: float | None = None) -> dict:
    """Compare-and-set mark key: the row is marked only if its revision is still
    the one fetched (0 for every source that is never revised). ``relevance``
    rides along when this run classified the signal (#1612); without it
    clear-api keeps the stored value (null when never classified)."""
    item = {"id": created["id"], "revision": created.get("revision") or 0}
    if relevance is not None:
        item["relevance"] = relevance
    return item


def _mark(items: list[dict], status: str) -> int:
    """Mark rows; returns how many were skipped because they changed meanwhile
    (picked up by the next run)."""
    if not items:
        return 0
    return len(items) - mark_signals_processed(items, status)


def _drain_signals_locked(context) -> dg.MaterializeResult:
    processed = dropped = requeued = failed = conflicts = 0
    deferred: set[str] = set()  # left NEW for want of a locator; seen again in each later batch
    # No usable LLM or gazetteer: locating would fail the same way for every signal.
    locating_unavailable: LLMUnavailableError | LocationsUnavailableError | None = None
    touched_events: set[str] = set()
    # Reset so the emitted fallback rate reflects THIS drain, not the worker's
    # whole lifetime (a serial drain owns the single-flight lock, so no other
    # drain is mutating these counters concurrently).
    reset_classifier_stats()
    reset_refused_writes()
    queues: list[str | None] = [None]  # None: every source, oldest-first
    capped = False
    while queues and not capped:
        source = queues.pop(0)
        for _ in range(_MAX_BATCHES):
            batch = _pending(source)
            if not batch:
                break
            done_ids: list[dict] = []
            failed_ids: list[dict] = []
            # Jev relevance per signal classified in this batch (#1612).
            relevances: dict[str, float] = {}
            _batch_relevances.set(relevances)
            for created in batch:
                if locating_unavailable and _needs_locating(created):
                    deferred.add(created["id"])  # would fail the same way: leave NEW, no attempt charged
                    continue
                try:
                    outcome = _process_one_signal(created, touched_events)
                except (LLMUnavailableError, LocationsUnavailableError) as exc:
                    # Can't locate: leave this one NEW without charging an attempt, defer the
                    # other signals that need locating, drain the rest, and fail the run at the end.
                    context.log.error("[classify_group] signal %s: can't locate (%s) — deferring", created["id"], exc)
                    locating_unavailable = exc
                    deferred.add(created["id"])
                    continue
                except Exception:  # noqa: BLE001 — isolate one signal's failure
                    # Transient (S3/clear-api blip) vs persistent: retry up to
                    # _MAX_SIGNAL_ATTEMPTS (leave NEW), then mark FAILED so a genuinely
                    # bad signal still leaves the queue instead of poisoning the head.
                    sid = created["id"]
                    attempts = _redis.incr(f"signal:attempts:{sid}")
                    _redis.expire(f"signal:attempts:{sid}", 86400)
                    if attempts >= _MAX_SIGNAL_ATTEMPTS:
                        context.log.exception(
                            "[classify_group] signal %s failed %d× — marking FAILED", sid, attempts
                        )
                        failed_ids.append(_item(created, relevances.get(sid)))
                        failed += 1
                    else:
                        context.log.warning(
                            "[classify_group] signal %s failed (attempt %d/%d) — leaving NEW for retry",
                            sid, attempts, _MAX_SIGNAL_ATTEMPTS,
                        )
                        requeued += 1
                    continue
                if outcome == _PROCESSED:
                    done_ids.append(_item(created, relevances.get(created["id"])))
                    processed += 1
                elif outcome == _DROP_DONE:
                    done_ids.append(_item(created))  # mark PROCESSED — leaves the queue
                    dropped += 1
                elif outcome == _DROP_FAILED:
                    failed_ids.append(_item(created))  # mark FAILED — leaves the queue
                    failed += 1
                else:  # _REQUEUE — transient, stays NEW for the next run
                    requeued += 1
            conflicts += _mark(done_ids, "PROCESSED")
            conflicts += _mark(failed_ids, "FAILED")
            # Cost guardrail: cap LLM spend per run (each processed signal makes a
            # rewrite call). The remainder stays NEW and drains on the next run.
            if processed >= settings.signal_max_signals_per_run:
                context.log.warning(
                    "[classify_group] hit per-run cap of %d processed signals — "
                    "stopping; remainder drains next run", settings.signal_max_signals_per_run,
                )
                capped = True
                break
            # Stop only when the batch advanced NOTHING — i.e. every row was a
            # transient requeue (lock contention). Permanent drops go into done/failed,
            # so a cutover backlog of legacy no-blob rows drains instead of deadlocking.
            if not done_ids and not failed_ids:
                break

        if source is None and locating_unavailable is not None:
            # Deferred rows now hold the head of the oldest-first queue, which has no cursor
            # past them: reach the sources that never locate through their own queries.
            queues = list(_SOURCES_NEVER_LOCATING)

    try:
        recompute = _drain_recomputes(
            context, touched_events, llm_budget=settings.signal_max_signals_per_run - processed,
        )
    finally:
        # Refresh the KB cards of every touched event (ADR-0006), even if the recompute
        # lane failed: the NEW lane's signals are already PROCESSED, so no later run would.
        _sync_event_cards(context, touched_events)
    conflicts += recompute.pop("conflicts")

    # Surface how often Jev served vs. failed (and got requeued). A sustained
    # Jev/OpenRouter outage shows up as a rising requeue count AND a high failure
    # rate here — emit the rate and log an error when it crosses the alert
    # threshold (makes a sustained outage page-able off logs).
    stats = classifier_stats_snapshot()
    jev_ok = stats.get("jev", 0)
    jev_failed = stats.get("jev_failed", 0)
    jev_total = jev_ok + jev_failed
    failure_rate = (jev_failed / jev_total) if jev_total else 0.0
    if jev_total and failure_rate >= settings.signal_jev_failure_alert_rate:
        context.log.error(
            "[classify_group] Jev failure rate %.0f%% (%d/%d) ≥ alert threshold %.0f%% — "
            "OpenRouter/Jev likely degraded; signals are being requeued, not classified",
            failure_rate * 100, jev_failed, jev_total,
            settings.signal_jev_failure_alert_rate * 100,
        )

    # Writes clear-api refused because a person decided the field (clear-api
    # ADR-0024): what a replay tried to change, and what its model calls cost.
    refused = refused_writes_snapshot()
    metadata = {
        "processed": processed, "dropped": dropped, "requeued": requeued, "failed": failed,
        "refused_severity_writes": refused["severity"], "refused_location_writes": refused["location"],
        "locate_deferred": len(deferred), "mark_conflicts": conflicts, **recompute,
        "jev_classified": jev_ok, "jev_failed": jev_failed,
        "jev_failure_rate": round(failure_rate, 4),
    }
    context.log.info("[classify_group] %s", " ".join(f"{k}={v}" for k, v in metadata.items()))
    if locating_unavailable is not None:
        # Everything else drained; fail so the outage is visible instead of a quiet backlog.
        raise locating_unavailable
    return dg.MaterializeResult(metadata=metadata)


def _member_text(member: dict) -> tuple[str | None, str | None]:
    """The (title, description) first grouping classified for an event member:
    its projected lake blob when there is one, else the DB fields."""
    fallback = (member.get("title"), member.get("description"))
    if not member.get("rawS3Key"):
        return fallback
    try:
        projected = project_signal(member)
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return fallback
        raise
    if isinstance(projected, str):  # unknown_source / no_blob
        return fallback
    _connector, view = projected
    return view.title, view.description


def _drain_recomputes(context, touched_events: set[str], llm_budget: int) -> dict:
    """Second lane: signals changed after grouping. Each affected event is
    recomputed once per batch; a row is marked only when all its events succeed,
    and attempted at most once per run. Runs after, and bounded apart from, the
    NEW lane so stuck recomputes never block first grouping."""
    counts = {"recompute_rows": 0, "recomputed_events": 0, "recompute_failed": 0,
              "recompute_deferred": 0, "recompute_stale": 0, "recompute_head_blocked": 0,
              "conflicts": 0}
    attempted: set[str] = set()

    def spend() -> None:
        # Charged as each rewrite starts: failed and stale-refused calls cost too.
        nonlocal llm_budget
        llm_budget -= 1

    for _ in range(_MAX_BATCHES):
        fetched = pending_recomputes(first=_BATCH_SIZE)
        rows = [r for r in fetched if r["id"] not in attempted]
        if not rows:
            # The query has no cursor: a head of rows left pending this run hides
            # every row behind it until it clears. Bounded today (only IDMC
            # revises signals, daily), so surface it rather than page past it.
            counts["recompute_head_blocked"] = len(fetched)
            break
        attempted.update(r["id"] for r in rows)
        counts["recompute_rows"] += len(rows)

        event_ids = list(dict.fromkeys(e["id"] for r in rows for e in r.get("events") or []))
        ok: set[str] = set()
        deferred: set[str] = set()
        stale: set[str] = set()
        for event_id in event_ids:
            try:
                # A refused write means the members moved after the read; not every
                # such change queues its own recompute, so re-read rather than skip.
                # Each re-read may rewrite again, so every attempt needs budget.
                recomputed = False
                for attempt in range(_STALE_RETRIES + 1):
                    if llm_budget <= 0:
                        break
                    try:
                        recompute_event(event_id, _member_text, on_rewrite=spend)
                        recomputed = True
                        break
                    except ClearApiStaleMembers:
                        if attempt == _STALE_RETRIES:
                            raise
                if not recomputed:
                    deferred.add(event_id)  # may need a rewrite; next run
                    continue
                touched_events.add(event_id)
                # Every time, not only on a rewrite: the rewrite saved its members
                # hash, so a retry after a lost enqueue reports no rewrite. Raises,
                # so the row stays pending; unchanged fields translate as a NOOP.
                for locale in configured_target_locales():
                    enqueue_translation("event", event_id, locale)
                ok.add(event_id)
                counts["recomputed_events"] += 1
            except ClearApiStaleMembers:
                stale.add(event_id)  # still moving; next run, without spending an attempt
                counts["recompute_stale"] += 1
            except EventRewriteFailed:
                # Aggregates were written before the rewrite failed: refresh the
                # card now, or a last failed attempt leaves superseded figures.
                touched_events.add(event_id)
                context.log.exception("[classify_group] rewrite of event %s failed", event_id)
            except Exception:  # isolate one event's failure
                context.log.exception("[classify_group] recompute of event %s failed", event_id)

        done: list[dict] = []
        failed: list[dict] = []
        for row in rows:
            row_events = {e["id"] for e in row.get("events") or []}
            if row_events & deferred:
                counts["recompute_deferred"] += 1
            elif row_events <= ok:
                done.append(_item(row))
            elif row_events <= ok | stale:
                pass  # left pending, no attempt spent
            else:
                # Own key per revision: NEW-lane failures and earlier revisions'
                # failures must not spend this correction's retry budget.
                key = f"signal:recompute_attempts:{row['id']}:{_item(row)['revision']}"
                attempts = _redis.incr(key)
                _redis.expire(key, 86400)
                if attempts >= _MAX_SIGNAL_ATTEMPTS:
                    failed.append(_item(row))
                    counts["recompute_failed"] += 1
        # A recompute re-processes signals that a run already finished: a replay.
        with pipeline_run(RUN_KIND_REPLAY):
            counts["conflicts"] += _mark(done, "PROCESSED") + _mark(failed, "FAILED")
        if deferred:
            break
    return counts


@dg.asset(
    name="classify_group",
    deps=_INGEST_DEPS,
    group_name="signals",
    automation_condition=_EAGER,
    description="Drain NEW signals from ALL sources → classify → group into events (+ enqueue event/location translation).",
)
def classify_group(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    return _drain_signals(context)


# ══════════════════════════════════════════════════════════════════════════════
# Stage 2 — alert (event-level, severity-gated by eventsPendingAlert)
# ══════════════════════════════════════════════════════════════════════════════

@dg.asset(
    name="alert",
    deps=["classify_group"],
    group_name="signals",
    automation_condition=_EAGER,
    description="Drain events pending alert (severity>=4, no alert yet) → escalate to alerts.",
)
def alert(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    # Staleness is enforced at the QUERY: eventsPendingAlert only returns events
    # whose latest signal is within alert_max_signal_age_hours, so the historical
    # backlog and backdated backfill (old ACLED events replayed on ingest) never
    # surface here — they're grouped into their event but not alerted. Every event
    # this returns is recent + severe → publish an alert. No archived-suppression
    # path (creating an alert row, even archived, still fanned out emails).
    alerted = failed = 0
    # clear-api records that a Live run raised each alert (clear-api ADR-0021).
    with pipeline_run(RUN_KIND_LIVE, run_id=dagster_run_id(context)):
        for _ in range(_MAX_BATCHES):
            events = events_pending_alert(
                first=_BATCH_SIZE,
                min_severity=_ALERT_MIN_SEVERITY,
                max_age_hours=settings.alert_max_signal_age_hours,
            )
            if not events:
                break
            made_progress = False
            for event in events:
                try:
                    escalate_to_alert(event)  # published
                except Exception:  # noqa: BLE001 — isolate one event's failure
                    context.log.exception("[alert] event %s failed", event.get("id"))
                    failed += 1
                    continue
                alerted += 1
                made_progress = True  # this event now has an alert → leaves the queue
            # Terminate when a batch produced no new alerts (every event errored).
            if not made_progress:
                break

    context.log.info("[alert] alerted=%d failed=%d", alerted, failed)
    return dg.MaterializeResult(metadata={"alerted": alerted, "failed": failed})


# ══════════════════════════════════════════════════════════════════════════════
# Stage 2b — alert email flush (the cadence behind clear-api's email batching)
# ══════════════════════════════════════════════════════════════════════════════

def _is_missing_flush_mutation(exc: Exception) -> bool:
    """True only for the one error that means "clear-api predates the queue".

    ``_execute`` raises ``ClearApiError`` for a schema mismatch *and* for
    ordinary client errors (401/403/429), so the message has to be read. It
    names the field it could not query, which is what distinguishes
    "flushAlertEmails does not exist" from "clear-api refused this request".
    """
    text = str(exc)
    return "schema mismatch" in text and "flushAlertEmails" in text


@dg.asset(
    name="alert_email_flush",
    group_name="signals",
    description="Send the alert emails clear-api queued, batched per recipient (digest above the threshold).",
)
def alert_email_flush(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Drive clear-api's alert-email flush.

    NOT eager on ``alert``. The whole point of the flush is to wait: it needs to
    see a recipient's load for the window before deciding whether their alerts
    go out one-by-one or as a single digest. Firing it the instant ``alert``
    materialises would hand every alert its own email again — exactly the
    behaviour clear #1731 removed, where one 3.7-second materialisation put 48
    messages in each matching subscriber's inbox.

    So it runs on an interval (``alert_email_flush_sensor``) and makes no
    decisions of its own: the threshold, the window and the caps all live in
    clear-api, which is the side that can count what a recipient is owed.
    """
    try:
        counts = flush_alert_emails()
    except ClearApiError as exc:
        # ONLY a missing mutation is a skip. `_execute` raises ClearApiError for
        # a schema mismatch, but the same class covers 401/403/429 and other
        # client errors — reporting those as "not deployed" would tell an
        # operator the wrong thing and hide a flush that is being rejected by a
        # clear-api that is perfectly well deployed. Anything else propagates
        # and fails the run, which is what should page.
        if not _is_missing_flush_mutation(exc):
            raise
        context.log.warning(
            "[alert-email] clear-api has no flushAlertEmails yet — alert emails stay "
            "queued until it is deployed: %s",
            exc,
        )
        return dg.MaterializeResult(metadata={"skipped": "clear-api not deployed"})

    context.log.info(
        "[alert-email] recipients=%s emails=%s individual=%s digested=%s digests=%s failed=%s",
        counts.get("recipients"), counts.get("emails"), counts.get("individual"),
        counts.get("digested"), counts.get("digests"), counts.get("failed"),
    )
    if counts.get("failed"):
        context.log.warning(
            "[alert-email] %s recipient(s) failed to send — their emails stay queued "
            "for the next flush",
            counts["failed"],
        )
    return dg.MaterializeResult(metadata={k: counts.get(k, 0) for k in (
        "recipients", "emails", "individual", "digested", "digests", "failed",
    )})


alert_email_flush_job = dg.define_asset_job(
    name="alert_email_flush_job", selection=[alert_email_flush], tags=max_runtime_tags(900)
)
# Ships RUNNING, and this is not a preference: `createAlert` no longer sends
# alert email itself, so with this sensor stopped subscribers receive NONE. The
# cadence is editable live from the sensor's cursor in the Dagster UI, which is
# the knob to reach for during an incident — it bounds how long an alert email
# waits and how much of a burst one flush sees.
alert_email_flush_sensor = build_poll_sensor(
    name="alert_email_flush_sensor",
    job=alert_email_flush_job,
    default_interval_minutes=settings.alert_email_flush_interval_minutes,
    default_status=dg.DefaultSensorStatus.RUNNING,
)


# ══════════════════════════════════════════════════════════════════════════════
# Stage 3 — translate
# ══════════════════════════════════════════════════════════════════════════════

_CANONICAL_FETCH = {
    "event": get_event_canonical,
    "crisis": get_crisis_canonical,
    "location": get_location_canonical,
    "situationAnalysis": get_situation_canonical,
    "analysis": get_analysis_canonical,
    # On demand: translated only into the locales a reviewer queued (see
    # translate_and_upsert's requested_locales), from the reporter's language.
    "groundMessage": get_ground_message_canonical,
}


@dg.asset(
    name="translate",
    deps=["classify_group", "alert"],
    group_name="signals",
    automation_condition=_EAGER,
    description="Drain the translation queue → translate entity fields into target locales → upsertTranslations.",
)
def translate(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    return _drain_translations(context)


def _drain_translations(context) -> dg.MaterializeResult:
    translated = cleared = requeued = failed = 0
    seen: set[tuple[str, str]] = set()  # entities attempted this run — never re-invoke

    def next_page() -> list[dict]:
        # On-demand requests jump the oldest-first queue: a reviewer is polling
        # the inbox for each one, while bulk rows can back up behind heavy
        # situation-analysis calls or a stuck head that ends the run early.
        urgent = [
            row for row in pending_translations(first=_BATCH_SIZE, entity_type="groundMessage")
            if (row["entityType"], row["entityId"]) not in seen
        ]
        return urgent or pending_translations(first=_BATCH_SIZE)

    for _ in range(_MAX_BATCHES):
        queue = next_page()
        if not queue:
            break
        # Collapse per-(entity, locale) rows to one translate call per entity —
        # translate_and_upsert handles every configured locale (or, for on-demand
        # types, exactly the queued ones) + clears the rows.
        entities: dict[tuple[str, str], set[str]] = {}
        for item in queue:
            entities.setdefault((item["entityType"], item["entityId"]), set()).add(item["locale"])

        made_progress = False
        for (entity_type, entity_id), locales in entities.items():
            if (entity_type, entity_id) in seen:
                continue  # already attempted this run — don't refetch / re-call the model
            seen.add((entity_type, entity_id))

            fetch = _CANONICAL_FETCH.get(entity_type)
            if fetch is None:
                # Unknown entityType shouldn't be enqueued — drop it so it can't
                # poison the oldest-first queue head.
                context.log.warning("[translate] unknown entityType %r — dropping", entity_type)
                _clear_translation_rows(entity_type, entity_id, locales)
                cleared += 1
                made_progress = True
                continue
            try:
                canonical = fetch(entity_id)
                if canonical is None:
                    # Entity deleted / not found — drop its queue rows.
                    _clear_translation_rows(entity_type, entity_id, locales)
                    cleared += 1
                    made_progress = True
                    continue
                outcome = translate_and_upsert(
                    entity_type, entity_id, canonical, requested_locales=locales,
                )
            except Exception:  # noqa: BLE001 — isolate one entity's failure
                context.log.exception("[translate] %s %s failed", entity_type, entity_id)
                failed += 1
                continue
            if outcome in (LOCKED, RETRY):
                # LOCKED: a peer holds it. RETRY: some fields failed and attempts
                # remain. Either way the rows stay queued — NOT progress.
                requeued += 1
            else:
                # TRANSLATED / NOOP / UNPARSEABLE all cleared the rows.
                if outcome == TRANSLATED:
                    translated += 1
                else:
                    cleared += 1
                made_progress = True
        # Stop only when a batch cleared nothing — every entity was locked or
        # left for a retry (both transient), or already seen this run.
        if not made_progress:
            break

    context.log.info(
        "[translate] translated=%d cleared=%d requeued=%d failed=%d",
        translated, cleared, requeued, failed,
    )
    return dg.MaterializeResult(
        metadata={"translated": translated, "cleared": cleared, "requeued": requeued, "failed": failed}
    )


def _clear_translation_rows(entity_type: str, entity_id: str, locales: set[str]) -> None:
    for locale in locales:
        try:
            mark_translated(entity_type, entity_id, locale)
        except Exception:  # noqa: BLE001 — queue cleanup must not fail the drain
            pass


# ── translate trigger ─────────────────────────────────────────────────────────
# `translate` is eager on classify_group / alert, so on its own it only runs
# when signal processing does. A reviewer's on-demand hotline translation
# (clear-api `requestGroundMessageTranslation`) is queued by a web request, not
# an upstream materialisation — nothing to be eager on, same reason the ground
# drains have their own sensors. This sensor drains the queue every interval
# regardless of signal traffic. Ships RUNNING: the inbox's "Translate" button
# sits on "queued" until it runs. Concurrent runs (this + the eager trigger)
# are safe — translate_and_upsert's per-entity Redis lock returns LOCKED and
# leaves the rows for the next tick.
translate_job = dg.define_asset_job(
    name="translate_job", selection=[translate], tags=max_runtime_tags(1800)
)
translate_drain_sensor = build_poll_sensor(
    name="translate_drain_sensor",
    job=translate_job,
    default_interval_minutes=settings.manual_poll_interval_minutes,
    default_status=dg.DefaultSensorStatus.RUNNING,
)


# ── manual-signal trigger ─────────────────────────────────────────────────────
# Manual signals and push feeds (sudan-war-x) materialise no ingest asset, so
# eager automation never fires for them. This sensor ticks classify_group on an
# interval to drain them (and acts as a safety net for any source). Ships
# RUNNING (settings.signals_drain_sensor_running): stopped, those signals sit NEW
# until some polled source happens to ingest. Concurrent runs are safe: the
# per-signal Redis lock + NEW→PROCESSED status markers make the drain idempotent.
classify_group_job = dg.define_asset_job(
    name="classify_group_job", selection=[classify_group], tags=max_runtime_tags(10800)
)
signals_drain_sensor = build_poll_sensor(
    name="signals_drain_sensor",
    job=classify_group_job,
    default_interval_minutes=settings.manual_poll_interval_minutes,
    default_status=(
        dg.DefaultSensorStatus.RUNNING
        if settings.signals_drain_sensor_running
        else dg.DefaultSensorStatus.STOPPED
    ),
)
