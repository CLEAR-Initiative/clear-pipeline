"""clear-api GraphQL client for the knowledge-base pipeline.

Mirrors clear-pipeline's client pattern so future readers can move
between the two codebases without re-learning:
  - httpx POST with ``Authorization: Bearer <api_key>``
  - 4xx are non-retryable (bug in caller); 5xx / connection errors
    retry with exponential backoff
  - a small, typed public API - one function per operation

No direct DB access. All knowledgebase writes and location lookups
route through clear-api so authz, schema validation, and pgvector
casts live in exactly one place.

Env vars:
    CLEAR_API_URL   - full GraphQL endpoint, e.g.
                      "http://localhost:4000/graphql"
    CLEAR_API_KEY   - pipeline-scoped API key (`sk_live_…`)
"""

from __future__ import annotations

import contextlib
import contextvars
import json
import logging
import os
import re
import time
from collections.abc import Iterator
from typing import Any

import httpx

from clear_pipeline.providers.situation_prose import extract_situation_prose

logger = logging.getLogger(__name__)


class GraphQLErrors(RuntimeError):
    """clear-api answered 200 with an ``errors`` array. ``errors`` keeps the
    parsed list so a caller can branch on ``extensions.code`` / ``subCode``
    instead of the stringified message. Retryable by ``_execute`` like any
    RuntimeError (a transient server-side state can look like this too)."""

    def __init__(self, errors: list[dict[str, Any]]) -> None:
        super().__init__(f"clear-api GraphQL errors: {errors}")
        self.errors = errors

    def codes(self) -> set[str]:
        return {str((e.get("extensions") or {}).get("code") or "") for e in self.errors}

    def sub_codes(self) -> set[str]:
        return {str((e.get("extensions") or {}).get("subCode") or "") for e in self.errors}

    def messages(self) -> str:
        """clear-api's own messages, joined — what a person should read."""
        return "; ".join(str(e.get("message") or "") for e in self.errors if e.get("message"))


class ClearApiError(RuntimeError):
    """Non-retryable clear-api failure - schema mismatch, auth error,
    validation reject, etc. Callers should surface + skip the batch
    rather than retrying and amplifying the bad request."""


class ClearApiNotFound(ClearApiError, GraphQLErrors):
    """The target row doesn't exist (GraphQL ``extensions.code ==
    "NOT_FOUND"``). An answer, not a transient failure, so never retried. A
    ``GraphQLErrors`` too, so ``codes()``-based handlers still see it."""


class ClearApiStaleMembers(ClearApiError, GraphQLErrors):
    """setEventAggregates refused a write computed from members that changed
    since they were read (``extensions.code == "STALE_EVENT_MEMBERS"``). A newer
    recompute supersedes it, so never retried."""


_RESOLVE_LOCATION = """
query ResolveKnowledgebaseLocation($pcode: String, $name: String, $adminLevel: Int) {
  resolveKnowledgebaseLocation(pcode: $pcode, name: $name, adminLevel: $adminLevel)
}
"""

_RESOLVE_DATA_SOURCE = """
mutation ResolveDataSource($name: String!, $homepage: String, $markTrusted: Boolean) {
  resolveDataSource(name: $name, homepage: $homepage, markTrusted: $markTrusted)
}
"""

_UPSERT_KNOWLEDGEBASE = """
mutation UpsertKnowledgebaseChunks(
  $reportId: String!,
  $reportTitle: String!,
  $sourceUrl: String!,
  $s3Key: String!,
  $publishedAt: DateTime!,
  $chunks: [KnowledgebaseChunkInput!]!,
  $figuresOnly: Boolean = false,
  $teamId: ID,
  $uploadedByUserId: ID,
) {
  upsertKnowledgebaseChunks(
    reportId: $reportId,
    reportTitle: $reportTitle,
    sourceUrl: $sourceUrl,
    s3Key: $s3Key,
    publishedAt: $publishedAt,
    chunks: $chunks,
    figuresOnly: $figuresOnly,
    teamId: $teamId,
    uploadedByUserId: $uploadedByUserId,
  ) {
    reportId
    chunksDeleted
    chunksInserted
  }
}
"""

_REPORT_FIGURES_PENDING_KB_MERGE = """
query ReportFiguresPendingKbMerge($limit: Int = 50) {
  reportFiguresPendingKbMerge(limit: $limit) {
    reportId
    reportTitle
    sourceUrl
    reportS3Key
    publishedAt
    teamId
    uploadedByUserId
    figureS3Key
    figureKind
    pageNumber
    title
    transcription
    locationIds
    locationPcodes
    eventTypes
    needSectors
    timeRangeStart
    timeRangeEnd
  }
}
"""

_SYNC_EVENT_CARDS = """
mutation SyncEventCards($eventIds: [String!]!) {
  syncEventCards(eventIds: $eventIds) {
    synced
    skipped
  }
}
"""

_UPSERT_REPORT_DATAPOINTS = """
mutation UpsertReportDatapoints($input: UpsertReportDatapointsInput!) {
  upsertReportDatapoints(input: $input) {
    reportId
    schemaVersion
    createdOrReplaced
  }
}
"""

_UPSERT_REPORT_FIGURES = """
mutation UpsertReportFigures($input: UpsertReportFiguresInput!) {
  upsertReportFigures(input: $input) {
    reportId
    count
  }
}
"""

_REFRESH_AGGREGATED_DATAPOINTS = """
mutation RefreshAggregatedDatapoints($from: DateTime!, $to: DateTime!, $schemaVersion: String!, $countryLocationId: String) {
  refreshAggregatedDatapoints(from: $from, to: $to, schemaVersion: $schemaVersion, countryLocationId: $countryLocationId) {
    computedBuckets
    supersededBuckets
    situationAnalysesInvalidated
    schemaVersion
  }
}
"""

_HAS_AGGREGATED_DATAPOINTS = """
query HasAggregatedDatapoints($schemaVersion: String!, $countryLocationId: String) {
  hasAggregatedDatapoints(schemaVersion: $schemaVersion, countryLocationId: $countryLocationId)
}
"""

_REPORT_DATAPOINT_EXISTS = """
query ReportDatapointExists($reportId: String!) {
  reportDatapoint(reportId: $reportId) {
    id
    schemaVersion
  }
}
"""

# Read-only introspection probe for the deploy-order preflight. Deliberately NOT
# `resolveDataSource` (a mutation that seeds a junk data_sources row on miss).
_PREFLIGHT_SOURCE_ATTRIBUTION = """
query PreflightSourceAttribution {
  __type(name: "UpsertReportDatapointsInput") {
    inputFields { name }
  }
}
"""

# ── Situation analysis ─────────────────────────────────────────────

_GET_SITUATION_ANALYSIS = """
query SituationAnalysis(
  $countryLocationId: String!,
  $windowKind: String,
  $windowStart: DateTime,
  $schemaVersion: String,
) {
  situationAnalysis(
    countryLocationId: $countryLocationId,
    windowKind: $windowKind,
    windowStart: $windowStart,
    schemaVersion: $schemaVersion,
  ) {
    data
    generatedAt
    windowKind
    windowStart
  }
}
"""


_GET_AGGREGATED_DATAPOINT = """
query AggregatedDatapoint(
  $locationId: String,
  $windowStart: DateTime!,
  $windowEnd: DateTime!,
  $windowKind: String!,
  $schemaVersion: String,
) {
  aggregatedDatapoint(
    locationId: $locationId,
    windowStart: $windowStart,
    windowEnd: $windowEnd,
    windowKind: $windowKind,
    schemaVersion: $schemaVersion,
  ) {
    id
    windowStart
    windowEnd
    windowKind
    locationId
    data
    contributingReportIds
    newestSourceAt
    oldestSourceAt
    dataQualityScore
    reportCount
    validFrom
    validTo
    schemaVersion
    onDemand
    estimatedCurrentTotals {
      displacement { total stock flowsSince t0 flowCount }
      returns { total stock flowsSince t0 flowCount }
    }
  }
}
"""

_GET_PIPELINE_COUNTRIES = """
query PipelineCountriesForSituation {
  pipelineCountries { name iso3 pcode bbox }
}
"""

# Source scorecard v1 (#1615): per data source, volume, days with no Signal,
# freshness against the expected cadence and ingest lag, computed by clear-api
# from the stored Signals. Read hourly and exported to the Pushgateway.
_GET_SOURCE_SCORECARD = """
query SourceScorecard($relevanceThreshold: Float) {
  sourceScorecard(input: { relevanceThreshold: $relevanceThreshold }) {
    measuredAt
    sources {
      source registered status cadenceDays signals daysMeasured daysWithoutSignal
      onScheduleDays freshnessSeconds silenceSeconds ingestLagMedianSeconds ingestLagP90Seconds negativeLagSignals
      scoredSignals relevantSignals
    }
    series { source day signals onSchedule }
  }
}
"""

# Location-metadata ingests (HAPI, IOM DTM) fetch external rows keyed by admin
# pcode and need to map them onto clear-api location ids. `locations(level:)`
# returns the whole admin layer at once so a caller can build a pcode→id map in
# one round-trip instead of N single resolves.
_GET_LOCATIONS_BY_LEVEL = """
query LocationsByLevel($level: Int!) {
  locations(level: $level) {
    id
    name
    level
    pCode
    population
  }
}
"""

_UPSERT_LOCATION_METADATA_BATCH = """
mutation UpsertLocationMetadataBatch($inputs: [UpsertLocationMetadataInput!]!) {
  upsertLocationMetadataBatch(inputs: $inputs) { id type }
}
"""

# We already have `resolveKnowledgebaseLocation` for pcode/name → id
# lookups. Situation-analysis needs the reverse - a specific country
# location by name - so we reuse that resolver by passing name only.

_UPSERT_SITUATION_ANALYSIS = """
mutation UpsertSituationAnalysis($input: UpsertSituationAnalysisInput!) {
  upsertSituationAnalysis(input: $input) {
    situationAnalysisId
    countryLocationId
    supersededPrevious
  }
}
"""

_UPSERT_ANALYSIS = """
mutation UpsertAnalysis($input: UpsertAnalysisInput!) {
  upsertAnalysis(input: $input) {
    analysisId
    supersededPrevious
    skipped
    reason
  }
}
"""

_GET_ANALYSIS = """
query GetAnalysis($frame: AnalysisFrameInput!, $schemaVersion: String) {
  analysis(frame: $frame, schemaVersion: $schemaVersion) {
    id
    data
    generatedAt
    windowStart
    windowEnd
    schemaVersion
  }
}
"""

# Without `$mode`: works against a clear-api that predates the
# KnowledgebaseSearchMode enum (ADR-0006). Only searches that set a mode need it.
_SEARCH_KNOWLEDGEBASE = """
query SearchKnowledgebaseForSituation(
  $query: String!,
  $filters: KnowledgebaseFilters,
  $limit: Int,
) {
  searchKnowledgebase(query: $query, filters: $filters, limit: $limit) {
    id
    reportId
    reportTitle
    sourceUrl
    publishedAt
    pageStart
    pageEnd
    chunkText
    score
    locationIds
    eventTypes
    needSectors
  }
}
"""

_SEARCH_KNOWLEDGEBASE_WITH_MODE = """
query SearchKnowledgebaseForSituation(
  $query: String!,
  $filters: KnowledgebaseFilters,
  $limit: Int,
  $mode: KnowledgebaseSearchMode,
) {
  searchKnowledgebase(query: $query, filters: $filters, limit: $limit, mode: $mode) {
    id
    reportId
    reportTitle
    sourceUrl
    publishedAt
    pageStart
    pageEnd
    chunkText
    score
    locationIds
    eventTypes
    needSectors
  }
}
"""


def _execute(
    query: str,
    variables: dict[str, Any] | None = None,
    *,
    retries: int = 3,
    api_key: str | None = None,
    timeout: float = 60,
) -> dict[str, Any]:
    """POST a GraphQL operation with the same retry semantics
    clear-pipeline uses.

    - 4xx → raise ``ClearApiError`` immediately, no retry (broken
      request; retrying just amplifies the damage - see
      clear-pipeline's populationDisplaced incident).
    - 5xx / connection errors → exponential backoff, up to
      ``retries`` attempts, then re-raise the last error.
    - ``errors`` in the JSON body → treated as a hard failure via
      ``RuntimeError`` (retryable - sometimes reflects transient
      server-side state like a lock conflict).
    """
    url = _require_env("CLEAR_API_URL")
    # The pipeline's own key by default; a Task Worker call passes the
    # `worker`-role key instead (see the Tasks section at the end).
    api_key = api_key or _require_env("CLEAR_API_KEY")

    headers = {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {api_key}",
    }
    payload: dict[str, Any] = {"query": query}
    if variables:
        payload["variables"] = variables

    for attempt in range(1, retries + 1):
        try:
            resp = httpx.post(url, json=payload, headers=headers, timeout=timeout)

            if 400 <= resp.status_code < 500:
                detail = (resp.text or "(empty)")[:4000]
                try:
                    body = resp.json()
                    if isinstance(body, dict) and body.get("errors"):
                        parsed = "; ".join(
                            e.get("message", "") for e in body["errors"] if isinstance(e, dict)
                        )
                        if parsed:
                            detail = (
                                parsed
                                if len(parsed) <= 4000
                                else f"{parsed[:800]} …[truncated]… {parsed[-3000:]}"
                            )
                except (ValueError, TypeError):
                    pass
                msg = (
                    f"clear-api {resp.status_code} (non-retryable) for {url}: {detail}"
                )
                logger.error(msg)
                raise ClearApiError(msg)

            resp.raise_for_status()
            result = resp.json()

            if "errors" in result:
                errs = result["errors"]
                err_text = str(errs)
                err_list = errs if isinstance(errs, list) else [errs]
                if any((e.get("extensions") or {}).get("code") == "NOT_FOUND" for e in err_list):
                    raise ClearApiNotFound(err_list)
                if any((e.get("extensions") or {}).get("code") == "STALE_EVENT_MEMBERS" for e in err_list):
                    raise ClearApiStaleMembers(err_list)
                # A schema/version mismatch — e.g. the signal-drain endpoints from
                # clear-api PR #127 not yet deployed — is PERMANENT, not transient.
                # Raise a clear, non-retryable error instead of retrying every
                # sensor tick with a generic message.
                if any(m in err_text for m in ("Cannot query field", "Unknown argument", "Unknown type")):
                    raise ClearApiError(
                        "clear-api schema mismatch — is clear-api PR #127 (signal/crisis/"
                        f"translation drain + eventsPendingAlert) deployed? {err_text[:300]}"
                    )
                logger.error("clear-api GraphQL errors: %s", errs)
                raise GraphQLErrors(err_list)

            return result["data"]

        except ClearApiError:
            raise
        except (httpx.HTTPError, RuntimeError) as exc:
            # A NOT_FOUND GraphQL error is permanent — the entity is gone, so
            # retrying never helps (and the translation drain relies on seeing it
            # promptly to drop the stale queue row). Other GraphQL errors can
            # reflect transient server state, so they still retry.
            if isinstance(exc, GraphQLErrors) and "NOT_FOUND" in exc.codes():
                raise
            if attempt < retries:
                wait = 2 ** attempt
                logger.warning(
                    "clear-api request failed (attempt %d/%d), retrying in %ds: %s",
                    attempt, retries, wait, exc,
                )
                time.sleep(wait)
            else:
                logger.error("clear-api request failed after %d attempts: %s", retries, exc)
                raise


# ────────────────────────────────────────────────────────────────────
# Public API - one function per operation
# ────────────────────────────────────────────────────────────────────


def resolve_location(
    *,
    pcode: str | None = None,
    name: str | None = None,
    admin_level: int | None = None,
) -> str | None:
    """Return the ``locations.id`` matching this LLM-emitted ref, or
    ``None`` when no match.

    Pcode wins over name; ``admin_level`` narrows the name match. The
    normalisation (case-insensitive, L4 exclusion) lives on the
    clear-api side so downstream callers don't reimplement it.
    """
    if not pcode and not name:
        return None
    data = _execute(
        _RESOLVE_LOCATION,
        {"pcode": pcode, "name": name, "adminLevel": admin_level},
    )
    return data.get("resolveKnowledgebaseLocation")


def resolve_data_source(
    *, name: str, homepage: str | None = None, mark_trusted: bool = False,
) -> str | None:
    """Resolve an organisation/source name to a ``data_sources`` id via
    clear-api's ``resolveDataSource`` mutation, creating an ungraded
    ``organisation`` row on miss.

    Used for both a figure's cited source (``source_name`` -> ``source_id``)
    and a report's publisher (ReliefWeb ``report.source`` -> the report's
    ``sourceId``). Returns the id, or ``None`` on empty input. See ADR-0004.

    ``mark_trusted`` grades the resolved source at the maximum reliability (4),
    overwriting any existing grade. Reserved for the publisher of a
    human-uploaded document — a team member deliberately uploaded it, so the
    source is trusted. Leave it False for every automated feed (ReliefWeb
    publishers and LLM-cited sources keep their expert-maintained grades).
    """
    if not name or not name.strip():
        return None
    data = _execute(
        _RESOLVE_DATA_SOURCE,
        {"name": name.strip(), "homepage": homepage, "markTrusted": mark_trusted},
    )
    return data.get("resolveDataSource")


def upsert_report_datapoints(
    *,
    report_id: str,
    report_title: str,
    source_url: str,
    published_at: str,
    reporting_period_start: str | None,
    reporting_period_end: str | None,
    location_ids: list[str],
    location_pcodes: list[str],
    event_types: list[str],
    total_affected: int | None,
    total_displaced: int | None,
    total_killed: int | None,
    data: dict[str, Any],
    schema_version: str,
    extracted_by_model: str,
    source_id: str | None = None,
) -> dict[str, Any]:
    """Replace the ``report_datapoints`` row for ``report_id``.

    The `data` blob follows the Pydantic sub-schema layout defined in
    ``datapoints_schemas.py`` - one top-level key per domain, each
    holding the domain's dumped model (or None if that domain's
    extraction failed and the operator wants to re-run it later).

    Timestamps are ISO-8601 strings; clear-api's DateTime scalar
    parses either date or datetime forms.
    """
    payload = {
        "reportId": report_id,
        "reportTitle": report_title,
        "sourceUrl": source_url,
        "publishedAt": published_at,
        "reportingPeriodStart": reporting_period_start,
        "reportingPeriodEnd": reporting_period_end,
        "locationIds": location_ids,
        "locationPcodes": location_pcodes,
        "eventTypes": event_types,
        "totalAffected": total_affected,
        "totalDisplaced": total_displaced,
        "totalKilled": total_killed,
        "data": data,
        "schemaVersion": schema_version,
        "extractedByModel": extracted_by_model,
        "sourceId": source_id,
    }
    result = _execute(_UPSERT_REPORT_DATAPOINTS, {"input": payload})
    return result["upsertReportDatapoints"]


_UPSERT_ANALYSIS_DATAPOINTS = """
mutation UpsertAnalysisDatapoints($input: UpsertAnalysisDatapointsInput!) {
  upsertAnalysisDatapoints(input: $input) {
    analysisId
    schemaVersion
    createdOrReplaced
  }
}
"""


def upsert_analysis_datapoints(
    *,
    analysis_id: str,
    data: dict[str, Any],
    contributing_report_ids: list[str],
    schema_version: str,
    origin: str | None = None,
    newest_source_at: str | None = None,
    oldest_source_at: str | None = None,
    data_quality_score: float | None = None,
    report_count: int | None = None,
) -> dict[str, Any]:
    """Upsert the analysis module's final numbers for one analysis generation
    (clear-api ``upsertAnalysisDatapoints``), keyed on ``analysis_id``.

    The ``data`` blob follows the same QualityEnvelope leaf structure as the
    aggregated-datapoints cache. Called by the assembly/publish stage once the
    ``analyses`` row for the generation exists (the FK is non-null)."""
    payload = {
        "analysisId": analysis_id,
        "data": data,
        "contributingReportIds": contributing_report_ids,
        "origin": origin,
        "newestSourceAt": newest_source_at,
        "oldestSourceAt": oldest_source_at,
        "dataQualityScore": data_quality_score,
        "reportCount": report_count,
        "schemaVersion": schema_version,
    }
    result = _execute(_UPSERT_ANALYSIS_DATAPOINTS, {"input": payload})
    return result["upsertAnalysisDatapoints"]


def upsert_report_figures(
    *,
    report_id: str,
    report_title: str,
    source_url: str,
    extracted_by_model: str,
    figures: list[dict[str, Any]],
) -> dict[str, Any]:
    """Replace the ``report_figures`` rows for ``report_id`` (delete-then-insert,
    same replace-on-reingest contract as ``upsert_report_datapoints``).

    Each entry in ``figures`` is a ``ReportFigureInput``: ``pageNumber`` +
    ``s3Key`` + ``kind`` are required; ``bbox`` / ``isFullPage`` /
    ``transcription`` / ``sourceId`` and the retrieval-tag arrays
    (``locationIds`` / ``locationPcodes`` / ``eventTypes`` / ``needSectors``) and
    ``timeRangeStart`` / ``timeRangeEnd`` are optional. Passing an empty
    ``figures`` list clears the report's figures — the desired behaviour when a
    re-ingest finds none.
    """
    payload = {
        "reportId": report_id,
        "reportTitle": report_title,
        "sourceUrl": source_url,
        "extractedByModel": extracted_by_model,
        "figures": figures,
    }
    result = _execute(_UPSERT_REPORT_FIGURES, {"input": payload})
    return result["upsertReportFigures"]


def has_aggregated_datapoints(
    schema_version: str, *, country_location_id: str | None = None,
) -> bool:
    """Cheap existence check - is there at least one current
    aggregated_datapoints row for this schema version (and, when
    ``country_location_id`` is given, for THAT country)?

    Used by the aggregation asset to distinguish a first-run backfill
    (needs a wide lookback window to catch existing history) from a
    routine weekly refresh (narrow window is enough). Scoping it to the
    country makes a newly-onboarded country's first run use the initial
    window even after other countries are already established.
    """
    data = _execute(
        _HAS_AGGREGATED_DATAPOINTS,
        {"schemaVersion": schema_version, "countryLocationId": country_location_id},
    )
    return bool(data.get("hasAggregatedDatapoints"))


def report_datapoints_exist(report_id: str, *, schema_version: str) -> bool:
    """True only when this report has an extracted ``report_datapoints`` row AT
    ``schema_version``.

    Lets the datapoint asset skip the 6 LLM extraction calls for a report a
    prior run already finished - but the version must match, or a schema bump
    could never re-extract: a v1 row would count as "done" under v2 forever,
    leaving the v2 aggregation buckets empty and the situation snapshots null.
    (`evals/assets.py` already keys its cache on schema_version the same way.)

    The DB is the source of truth on purpose - the S3 debug snapshot is written
    BEFORE the upsert, so it can't confirm the write actually landed.
    """
    data = _execute(_REPORT_DATAPOINT_EXISTS, {"reportId": report_id})
    row = data.get("reportDatapoint")
    return bool(row) and row.get("schemaVersion") == schema_version


def _is_introspection_disabled(exc: ClearApiError) -> bool:
    """True when a ClearApiError is clear-api refusing GraphQL introspection.
    Production Apollo runs with ``introspection: false``, so a ``__type``/``__schema``
    query 400s with ``INTROSPECTION_DISABLED``. The message carries the raw body."""
    text = str(exc)
    return "INTROSPECTION_DISABLED" in text or "introspection is not allowed" in text


def supports_source_attribution() -> bool:
    """True when the deployed clear-api understands source attribution — i.e. its
    ``UpsertReportDatapointsInput`` exposes ``sourceId`` (clear-api PR #110).

    A read-only introspection probe, NOT ``resolve_data_source`` (a mutation that
    would seed a junk ``data_sources`` row on every check). Used as a deploy-order
    preflight: schema v2 sends ``sourceId`` unconditionally, so running against an
    undeployed clear-api would 400 every report AFTER paying for its 6 LLM calls
    and finish the run green with zero data.

    PRODUCTION disables GraphQL introspection (``introspection: false``), so the
    ``__type`` probe 400s there with ``INTROSPECTION_DISABLED``. We cannot verify
    the schema that way in prod, so we assume source attribution IS deployed (it
    has been live since PR #110) and let the real upsert fail loudly if it somehow
    is not — rather than hard-failing the whole run on a probe prod can't answer.
    The introspection check still runs normally in dev, where it stays enabled.
    """
    try:
        data = _execute(_PREFLIGHT_SOURCE_ATTRIBUTION)
    except ClearApiError as exc:
        if _is_introspection_disabled(exc):
            logger.warning(
                "clear-api introspection is disabled (production) — cannot verify "
                "UpsertReportDatapointsInput.sourceId via __type; assuming source "
                "attribution is deployed. The upsert still 400s loudly if it is not."
            )
            return True
        raise
    type_ = data.get("__type") or {}
    fields = type_.get("inputFields") or []
    return any(f.get("name") == "sourceId" for f in fields)


def refresh_aggregated_datapoints(
    *,
    from_iso: str,
    to_iso: str,
    schema_version: str,
    country_location_id: str | None = None,
) -> dict[str, Any]:
    """Trigger clear-api's four-tier aggregation refresh for every
    report whose ``reportingPeriodEnd`` falls in ``[from_iso, to_iso]``.
    When ``country_location_id`` is given the refresh is SCOPED to that
    country's subtree, so a per-country partition run recomputes only its
    own buckets instead of a redundant global pass.

    Returns the server-side summary: ``{ computedBuckets,
    supersededBuckets, schemaVersion }``. clear-api walks the
    hierarchy (A2 → A1 → A0) internally so a single call refreshes
    weekly-A2, monthly-A1, yearly-country, and all-time-country
    tiers atomically per bucket.
    """
    data = _execute(
        _REFRESH_AGGREGATED_DATAPOINTS,
        {
            "from": from_iso,
            "to": to_iso,
            "schemaVersion": schema_version,
            "countryLocationId": country_location_id,
        },
    )
    return data["refreshAggregatedDatapoints"]


def upsert_knowledgebase_chunks(
    *,
    report_id: str,
    report_title: str,
    source_url: str,
    s3_key: str,
    published_at: str,
    chunks: list[dict[str, Any]],
    figures_only: bool = False,
    team_id: str | None = None,
    uploaded_by_user_id: str | None = None,
) -> dict[str, int]:
    """Replace all knowledgebase rows for ``report_id`` with ``chunks``.

    ``published_at`` and per-chunk ``time_range_start`` / ``time_range_end``
    are passed as ISO-8601 strings so the caller doesn't have to
    remember Python-side datetime serialisation quirks. clear-api's
    DateTime scalar accepts either.

    When ``figures_only`` is true, the server deletes only this report's FIGURE
    rows (``figure_s3_key IS NOT NULL``) before inserting, leaving its text
    chunks untouched — used by the figure→KB sync to attach figures to a report
    whose text was ingested in an earlier run. Every chunk must then be a figure
    chunk (``figureS3Key`` set) or clear-api rejects the call. Default false =
    the original replace-all-for-report behaviour.

    ``team_id`` / ``uploaded_by_user_id`` attribute a team-scoped manual upload
    (Cap 1); stored on every chunk so a team-scoped read can filter by team.
    Both None for the weekly ReliefWeb ingest. An empty string is normalised to
    None so a blank config value doesn't persist as ``""``.

    Returns the summary counts the server logs.
    """
    data = _execute(
        _UPSERT_KNOWLEDGEBASE,
        {
            "reportId": report_id,
            "reportTitle": report_title,
            "sourceUrl": source_url,
            "s3Key": s3_key,
            "publishedAt": published_at,
            "chunks": chunks,
            "figuresOnly": figures_only,
            "teamId": team_id or None,
            "uploadedByUserId": uploaded_by_user_id or None,
        },
    )
    result = data["upsertKnowledgebaseChunks"]
    return {
        "reportId": result["reportId"],
        "chunksDeleted": int(result["chunksDeleted"]),
        "chunksInserted": int(result["chunksInserted"]),
    }


def report_figures_pending_kb_merge(limit: int = 50) -> list[dict[str, Any]]:
    """Figures captured into ``report_figures`` that belong in the KB but aren't
    merged yet — the work queue the figure→KB sync drains.

    Bounded by REPORTS (not figures): returns every figure for up to ``limit``
    reports that have KB text but at least one unmerged figure. The sync groups
    these by ``reportId`` and sends one ``figures_only`` upsert per report.
    Each row carries the report-level fields (title/url/pdf-key/date, from the
    report's existing KB rows) plus the figure fields and raw ``transcription``.
    """
    data = _execute(_REPORT_FIGURES_PENDING_KB_MERGE, {"limit": limit})
    return data.get("reportFiguresPendingKbMerge") or []


def sync_event_cards(event_ids: list[str]) -> dict[str, int]:
    """Synthesise + embed + upsert incident-tier "event cards" into
    ``events_index`` for the given events (ADR-0006, incident tier of
    searchKnowledgebase). Called after the signal→event grouping drain so the
    incident tier stays fresh. Idempotent (replace-on-revise, keyed by event id).
    Returns ``{synced, skipped}``."""
    if not event_ids:
        return {"synced": 0, "skipped": 0}
    data = _execute(_SYNC_EVENT_CARDS, {"eventIds": list(event_ids)})
    result = data["syncEventCards"]
    return {"synced": int(result["synced"]), "skipped": int(result["skipped"])}


def get_situation_analysis(
    *,
    country_location_id: str,
    window_kind: str,
    window_start: str,
    schema_version: str | None = None,
) -> dict[str, Any] | None:
    """Fetch the current situation-analysis snapshot for one bucket.

    Buckets are keyed (country, window_kind, window_start), so both are
    required here - clear-api only derives a start for the yearly kind and
    rejects a finer kind without one. Used by the generator to read the
    PRECEDING period's snapshot so it can diff against it for the "what
    changed" notes. Returns None when that bucket has no snapshot.
    """
    data = _execute(
        _GET_SITUATION_ANALYSIS,
        {
            "countryLocationId": country_location_id,
            "windowKind": window_kind,
            "windowStart": window_start,
            "schemaVersion": schema_version,
        },
    )
    return data.get("situationAnalysis")


def get_aggregated_datapoint(
    *,
    location_id: str | None,
    window_start: str,
    window_end: str,
    window_kind: str,
    schema_version: str | None = None,
) -> dict[str, Any] | None:
    """Fetch a single aggregated-datapoints bucket. Returns None when
    no snapshot exists (cache miss AND no contributing reports).

    Used by the situation-analysis generator to hoist the deterministic
    Datapoints component out of the pre-computed cache."""
    data = _execute(
        _GET_AGGREGATED_DATAPOINT,
        {
            "locationId": location_id,
            "windowStart": window_start,
            "windowEnd": window_end,
            "windowKind": window_kind,
            "schemaVersion": schema_version,
        },
    )
    return data.get("aggregatedDatapoint")


def get_pipeline_countries() -> list[dict[str, Any]]:
    """Countries the pipeline currently publishes analysis / ingests context
    for. Each row is ``{name, iso3, bbox}`` - ``iso3`` scopes external-API
    ingests (HAPI ``location_code``, IOM DTM ``Admin0Pcode``)."""
    data = _execute(_GET_PIPELINE_COUNTRIES)
    return data.get("pipelineCountries") or []


def get_source_scorecard(relevance_threshold: float) -> dict[str, Any]:
    """The source scorecard over the last 30 days (#1615): ``measuredAt``,
    ``sources`` (one row per source) and ``series`` (per source and measured
    day). Each source also counts its scored Signals and those at or above
    ``relevance_threshold`` (#1617). Unknown values come back as None, never 0."""
    data = _execute(_GET_SOURCE_SCORECARD, {"relevanceThreshold": relevance_threshold}, retries=2)
    card = data.get("sourceScorecard")
    if not card or not isinstance(card.get("sources"), list):
        raise RuntimeError("sourceScorecard returned no sources list")
    return card


def get_locations_by_level(level: int) -> list[dict[str, Any]]:
    """Every clear-api location at one admin level (``{id, name, level, pCode,
    population}``). Location-metadata ingests use this to build a pcode→id map
    for the level they're writing, rather than resolving pcodes one at a time."""
    data = _execute(_GET_LOCATIONS_BY_LEVEL, {"level": level})
    return data.get("locations") or []


# Upsert chunking. Each chunk is one clear-api DB transaction, and clear-api's
# Postgres is reached over an SSH tunnel - so the cost is dominated by BYTES
# moved (payload in + the unchanged-guard reading open rows + reading the result
# back), not row count. A fixed row count is wrong: 50 humanitarian-needs blobs
# (~100 KB each, finely disaggregated PIN) is ~5 MB/chunk and times out, while 50
# tiny funding blobs is nothing. So chunk by cumulative payload BYTES, with a row
# cap as a backstop. Tune with LOCATION_METADATA_UPSERT_MAX_BYTES /
# LOCATION_METADATA_UPSERT_CHUNK.
#
# Read lazily (not at import): every defs/ module calls load_dotenv AFTER
# importing this provider, so import-time os.environ.get would miss .env - the
# documented knobs would silently never apply. Parsing is defensive: a bad value
# logs and falls back rather than raising at import and taking down the whole
# Dagster code location.
_DEFAULT_UPSERT_MAX_BYTES = 400_000
_DEFAULT_UPSERT_MAX_ROWS = 50


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
        if value <= 0:
            raise ValueError("must be positive")
        return value
    except ValueError:
        logger.warning("%s=%r is not a positive integer - using default %d", name, raw, default)
        return default


def _upsert_max_bytes() -> int:
    return _int_env("LOCATION_METADATA_UPSERT_MAX_BYTES", _DEFAULT_UPSERT_MAX_BYTES)


def _upsert_max_rows() -> int:
    return _int_env("LOCATION_METADATA_UPSERT_CHUNK", _DEFAULT_UPSERT_MAX_ROWS)


def _size_chunks(rows: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Split rows into chunks bounded by cumulative byte size (and a row cap). A
    single row larger than the byte cap still goes in its own chunk - we never
    split one blob. The whole row is measured (locationId + type + the JSON
    envelope, not just ``data``), since bytes over the DB tunnel are the cost."""
    max_bytes = _upsert_max_bytes()
    max_rows = _upsert_max_rows()
    chunks: list[list[dict[str, Any]]] = []
    cur: list[dict[str, Any]] = []
    cur_bytes = 0
    for row in rows:
        row_bytes = len(json.dumps(row, default=str))
        if cur and (cur_bytes + row_bytes > max_bytes or len(cur) >= max_rows):
            chunks.append(cur)
            cur, cur_bytes = [], 0
        cur.append(row)
        cur_bytes += row_bytes
    if cur:
        chunks.append(cur)
    return chunks


def upsert_location_metadata_batch(
    rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Bulk-upsert location-metadata rows. Each row is ``{locationId, type,
    data}``; clear-api closes the currently-open row for each (locationId, type)
    and inserts the new one in a single transaction (bitemporal), skipping rows
    whose blob is unchanged. Rows whose ``locationId`` doesn't exist are skipped
    server-side. Requires the pipeline API key to carry the admin/pipeline role.

    Sent in payload-size-bounded chunks so a large batch (many locations, or big
    blobs) can't blow the request/transaction timeout over the DB tunnel. Returns
    every current row clear-api reported across the chunks."""
    if not rows:
        return []
    out: list[dict[str, Any]] = []
    chunks = _size_chunks(rows)
    logger.info(
        "[location_metadata] upserting %d rows in %d size-bounded chunk(s)",
        len(rows), len(chunks),
    )
    for chunk in chunks:
        data = _execute(_UPSERT_LOCATION_METADATA_BATCH, {"inputs": chunk})
        out.extend(data.get("upsertLocationMetadataBatch") or [])
    return out


def resolve_country_location_id(
    country_name: str, *, pcode: str | None = None,
) -> str | None:
    """Reverse-lookup a country's admin-0 `locations.id`. Resolves by PCODE first
    (the strong, name-independent key — `resolveKnowledgebaseLocation` prefers
    pcode over name), falling back to the name at admin_level=0. Prefer passing
    the pcode: the backfilled A0 name is often the long official form
    ("Venezuela (Bolivarian Republic of)") that an exact-name lookup misses."""
    return resolve_location(pcode=pcode, name=country_name, admin_level=0)


def resolve_country_location_id_by_iso3(iso3: str) -> str | None:
    """A country's admin-0 `locations.id` from its ISO3 — the reliefweb partition
    key. Looks the country up in `pipelineCountries` (by iso3) for its pcode +
    name, then resolves by PCODE (name fallback). Returns None when the iso3 isn't
    a configured pipeline country or nothing resolves — the aggregation asset then
    forces the wider initial window rather than silently under-refreshing."""
    row = next(
        (c for c in get_pipeline_countries() if (c.get("iso3") or "").lower() == iso3.lower()),
        None,
    )
    if row is None:
        return None
    return resolve_country_location_id(row["name"], pcode=row.get("pcode"))


def search_knowledgebase(
    *,
    query: str,
    filters: dict[str, Any] | None = None,
    limit: int = 10,
    mode: str | None = None,
) -> list[dict[str, Any]]:
    """Hybrid dense + BM25 retrieval over the knowledgebase.

    ``mode`` selects clear-api's report/incident merge (ADR-0006): None lets
    the API decide (AUTO), ``"FRAME"`` returns a recency-ordered report band
    plus a guaranteed incident band for a location/time frame.

    Returns a list of hits ordered by RRF score, each carrying its
    source report metadata + page range so the narrative generator
    can attribute bullets back to reports without a second lookup.

    Filters mirror `KnowledgebaseFilters` on the GraphQL side -
    passing None applies no filter (semantic ranking only). For the
    situation-analysis path we skip location filtering because
    knowledgebase rows are tagged at admin-2 level but our scope is
    the country (A0); semantic relevance handles the geo scoping.
    """
    variables: dict[str, Any] = {"query": query, "filters": filters, "limit": limit}
    if mode:
        variables["mode"] = mode
    data = _execute(_SEARCH_KNOWLEDGEBASE_WITH_MODE if mode else _SEARCH_KNOWLEDGEBASE, variables)
    return data.get("searchKnowledgebase") or []


def upsert_situation_analysis(
    *,
    country_location_id: str,
    window_start: str,
    window_end: str,
    window_kind: str,
    data: dict[str, Any],
    source_report_ids: list[str],
    aggregated_datapoint_id: str | None,
    generated_by_model: str,
    generation_cost_usd: float | None,
    schema_version: str,
) -> dict[str, Any]:
    """Insert a new situation-analysis snapshot and supersede the
    previous "current" row for the same
    (country, window_kind, window_start, schema_version). One
    transaction on the clear-api side - no half-written state on
    partial failure.

    `window_kind` ("yearly") is part of the bucket key; `window_end` is
    stored but never matched on. The two sides build the calendar window
    independently, in different languages, so an end-of-day that differs
    by a millisecond would otherwise write rows no reader could find.
    """
    payload = {
        "countryLocationId": country_location_id,
        "windowStart": window_start,
        "windowEnd": window_end,
        "windowKind": window_kind,
        "data": data,
        "sourceReportIds": source_report_ids,
        "aggregatedDatapointId": aggregated_datapoint_id,
        "generatedByModel": generated_by_model,
        "generationCostUsd": generation_cost_usd,
        "schemaVersion": schema_version,
    }
    result = _execute(_UPSERT_SITUATION_ANALYSIS, {"input": payload})
    return result["upsertSituationAnalysis"]


def upsert_analysis(
    *,
    location_ids: list[str],
    event_types: list[str],
    need_sectors: list[str],
    window_start: str,
    window_end: str | None,
    data: dict[str, Any],
    source_report_ids: list[str],
    generated_by_model: str,
    generation_cost_usd: float | None,
    generation_input_tokens: int | None = None,
    generation_output_tokens: int | None = None,
    schema_version: str,
    force: bool = False,
) -> dict[str, Any]:
    """Insert a unified frame-scoped analysis snapshot and supersede the
    previous "current" row for the same (frame, schema_version) — ADR-0007's
    generalisation of `upsert_situation_analysis`. One transaction on the
    clear-api side.

    The frame is the array columns + window: clear-api canonicalises the arrays
    (sort + de-dupe) the same way `frame.Frame` does, and `window_end=None`
    addresses the rolling ("to present") row.

    ``force`` bypasses clear-api's 24h regeneration floor (ADR-0008). Returns
    ``{analysisId, supersededPrevious, skipped, reason}`` — ``skipped=True`` when
    the floor made the write a no-op (only ``lastSyncedAt`` bumped).
    """
    payload = {
        "locationIds": location_ids,
        "eventTypes": event_types,
        "needSectors": need_sectors,
        "windowStart": window_start,
        "windowEnd": window_end,
        "data": data,
        "sourceReportIds": source_report_ids,
        "generatedByModel": generated_by_model,
        "generationCostUsd": generation_cost_usd,
        "generationInputTokens": generation_input_tokens,
        "generationOutputTokens": generation_output_tokens,
        "schemaVersion": schema_version,
        "force": force,
    }
    result = _execute(_UPSERT_ANALYSIS, {"input": payload})
    return result["upsertAnalysis"]


_UPSERT_NODE_ANALYSES = """
mutation UpsertNodeAnalyses($input: UpsertNodeAnalysesInput!) {
  upsertNodeAnalyses(input: $input) { upserted }
}
"""


def upsert_node_analyses(
    *,
    location_ids: list[str],
    event_types: list[str],
    need_sectors: list[str],
    window_start: str,
    window_end: str | None,
    schema_version: str,
    nodes: list[dict[str, Any]],
) -> dict[str, Any]:
    """Upsert the per-node results of an on-demand node **deep-dive** — one row
    per ``(frame, taxonomy node)`` (decision A). Unlike ``upsert_analysis`` (a
    single frame-scoped situation snapshot), a deep-dive generates a handful of
    SELECTED taxonomy leaves (L2/L3), each surfaced independently so a UI can read
    exactly the nodes the user drilled into.

    ``nodes`` are already in clear-api shape — each
    ``{nodeKey, nodeName, task, level, data, status, sourceReportIds,
    generatedByModel, generationCostUsd, generationInputTokens,
    generationOutputTokens}``. The frame addresses the rows the same way as
    ``upsert_analysis`` (array columns + window; ``window_end=None`` is rolling).
    Returns ``{upserted}``.
    """
    payload = {
        "frame": {
            "locationIds": location_ids,
            "eventTypes": event_types,
            "needSectors": need_sectors,
            "windowStart": window_start,
            "windowEnd": window_end,
        },
        "schemaVersion": schema_version,
        "nodes": nodes,
    }
    result = _execute(_UPSERT_NODE_ANALYSES, {"input": payload})
    return result["upsertNodeAnalyses"]


_FRAME_EVIDENCE_WATERMARK = """
query FrameEvidenceWatermark($frame: AnalysisFrameInput!) {
  frameEvidenceWatermark(frame: $frame) {
    latestEvidenceAt
    evidenceCount
  }
}
"""

_TOUCH_ANALYSIS_SYNCED = """
mutation TouchAnalysisSynced($frame: AnalysisFrameInput!) {
  touchAnalysisSynced(frame: $frame)
}
"""


def get_frame_evidence_watermark(
    *,
    location_ids: list[str],
    event_types: list[str],
    need_sectors: list[str],
    window_start: str,
    window_end: str | None,
) -> dict[str, Any]:
    """Latest-evidence watermark for a frame (ADR-0008) — ``latestEvidenceAt``
    (max knowledgebase ingestion time) + ``evidenceCount``. The drain compares
    ``latestEvidenceAt`` to the live analysis's ``generatedAt`` to decide whether
    new evidence warrants a regeneration."""
    frame = {
        "locationIds": location_ids,
        "eventTypes": event_types,
        "needSectors": need_sectors,
        "windowStart": window_start,
        "windowEnd": window_end,
    }
    data = _execute(_FRAME_EVIDENCE_WATERMARK, {"frame": frame})
    return data["frameEvidenceWatermark"]


def touch_analysis_synced(
    *,
    location_ids: list[str],
    event_types: list[str],
    need_sectors: list[str],
    window_start: str,
    window_end: str | None,
) -> bool:
    """Bump the current analysis row's ``lastSyncedAt`` for a frame WITHOUT
    regenerating (ADR-0008) — used when the drain's gate decides to skip. Returns
    False when no current row exists for the frame."""
    frame = {
        "locationIds": location_ids,
        "eventTypes": event_types,
        "needSectors": need_sectors,
        "windowStart": window_start,
        "windowEnd": window_end,
    }
    data = _execute(_TOUCH_ANALYSIS_SYNCED, {"frame": frame})
    return bool(data.get("touchAnalysisSynced"))


def get_analysis(
    *,
    location_ids: list[str],
    event_types: list[str],
    need_sectors: list[str],
    window_start: str,
    window_end: str | None,
    schema_version: str,
) -> dict[str, Any] | None:
    """Read the current unified analysis for a frame (ADR-0007). Used to fetch
    the prior generation to diff "what changed" against — called BEFORE
    ``upsert_analysis`` supersedes it. Returns the row (incl. ``data`` +
    ``generatedAt``) or None when no analysis exists for the frame yet."""
    frame = {
        "locationIds": location_ids,
        "eventTypes": event_types,
        "needSectors": need_sectors,
        "windowStart": window_start,
        "windowEnd": window_end,
    }
    data = _execute(_GET_ANALYSIS, {"frame": frame, "schemaVersion": schema_version})
    return data.get("analysis")


# The on-demand node deep-dive selection (analysis-node-deepdive) is a field that
# exists on clear-api ONLY after its PR #345 + migration deploy — and selecting an
# unknown GraphQL field fails the whole query. So `taxonomyNodeKeys` is requested
# only when ANALYSIS_NODE_DEEPDIVE is enabled: flip it on once BOTH sides are
# deployed to activate deep-dives (the drain then routes node requests to the
# per-node path); until then the query stays compatible with the pre-migration
# schema. Keep the flag in lockstep with clear-api emitting node requests — while
# it is off, a node request would silently take the frame-level path.
def _node_deepdive_enabled() -> bool:
    return (os.environ.get("ANALYSIS_NODE_DEEPDIVE") or "").strip().lower() in (
        "1", "true", "yes", "on",
    )


def _pending_analyses_query() -> str:
    node_field = "    taxonomyNodeKeys\n" if _node_deepdive_enabled() else ""
    return f"""
query PendingAnalyses($limit: Int) {{
  pendingAnalyses(limit: $limit) {{
    id
    locationIds
    eventTypes
    needSectors
    windowStart
    windowEnd
{node_field}    teamId
    force
  }}
}}
"""

_MARK_ANALYSIS_REQUEST_GENERATED = """
mutation MarkAnalysisRequestGenerated($id: String!) {
  markAnalysisRequestGenerated(id: $id) { id status }
}
"""

_MARK_ANALYSIS_REQUEST_FAILED = """
mutation MarkAnalysisRequestFailed($id: String!, $error: String) {
  markAnalysisRequestFailed(id: $id, error: $error) { id status attempts }
}
"""


def get_pending_analyses(*, limit: int = 20) -> list[dict[str, Any]]:
    """Drain the on-demand analysis request queue (ADR-0007 §4). Returns the
    oldest PENDING requests (each a frame) for the generation sensor to process."""
    data = _execute(_pending_analyses_query(), {"limit": limit})
    return data.get("pendingAnalyses") or []


def mark_analysis_request_generated(request_id: str) -> dict[str, Any]:
    """Mark a drained request GENERATED after its analysis was upserted."""
    result = _execute(_MARK_ANALYSIS_REQUEST_GENERATED, {"id": request_id})
    return result["markAnalysisRequestGenerated"]


def mark_analysis_request_failed(request_id: str, error: str | None = None) -> dict[str, Any]:
    """Record a generation failure on a request (bumps its attempt counter)."""
    result = _execute(
        _MARK_ANALYSIS_REQUEST_FAILED, {"id": request_id, "error": error}
    )
    return result["markAnalysisRequestFailed"]


_DUE_ANALYSIS_AUTOMATIONS = """
query DueAnalysisAutomations($limit: Int) {
  dueAnalysisAutomations(limit: $limit) {
    id
    locationIds
    eventTypes
    needSectors
    windowStart
    cadence
    teamId
  }
}
"""

_MARK_ANALYSIS_AUTOMATIONS_RAN = """
mutation MarkAnalysisAutomationsRan($ids: [String!]!) {
  markAnalysisAutomationsRan(ids: $ids)
}
"""


def get_due_analysis_automations(*, limit: int = 100) -> list[dict[str, Any]]:
    """Drain the scheduler queue (ADR-0007 §5): enabled automations that are DUE
    (never run, or nextRunAt passed). Each is a rolling frame; the drain groups
    them by frame and regenerates each at the minimum cadence."""
    data = _execute(_DUE_ANALYSIS_AUTOMATIONS, {"limit": limit})
    return data.get("dueAnalysisAutomations") or []


def mark_analysis_automations_ran(ids: list[str]) -> int:
    """Stamp lastRunAt + nextRunAt (per each row's cadence) on the automations
    whose frame was just regenerated. Returns the count updated."""
    result = _execute(_MARK_ANALYSIS_AUTOMATIONS_RAN, {"ids": ids})
    return result.get("markAnalysisAutomationsRan") or 0


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing env var {name}. Set it in .env or export it.")
    return value


# ═══════════════════════════════════════════════════════════════════════════
# Signal / event / alert / crisis operations (ported from clear-pipeline).
# Ported callers catch GraphQLClientError; it is the same as ClearApiError.
# ═══════════════════════════════════════════════════════════════════════════

GraphQLClientError = ClearApiError

# ─── Mutations ────────────────────────────────────────────────────────────────

CREATE_SIGNAL = """
mutation CreateSignal($input: CreateSignalInput!) {
  createSignal(input: $input) {
    id
    title
    severity
    casualties
    externalId
    publishedAt
    originLocation { id name level ancestorIds }
    destinationLocation { id name level ancestorIds }
    generalLocation { id name level ancestorIds }
    # If the API returned an existing row (idempotent ingest), it may
    # already be linked to an event from a prior run. group_signal uses
    # this to short-circuit — a signal that already has an event must not
    # spawn another one.
    events { id title types severity casualties populationAffected }
  }
}
"""

UPDATE_SIGNAL_CONTENT = """
mutation UpdateSignalContent($input: UpdateSignalContentInput!) {
  updateSignalContent(input: $input) {
    id
    contentHash
    retracted
    revision
    rawS3Key
    lastRevisedAt
  }
}
"""

# gx's create: CREATE_SIGNAL plus the fields gx compares to decide a follow-up
# update. Separate so production ingest never selects fields an older clear-api lacks.
CREATE_SIGNAL_FOR_SYNC = """
mutation CreateSignalForSync($input: CreateSignalInput!) {
  createSignal(input: $input) {
    id
    externalId
    contentHash
    retracted
    rawS3Key
  }
}
"""

UPDATE_SIGNAL_SEVERITY = """
mutation UpdateSignalSeverity($id: String!, $severity: Int!) {
  updateSignalSeverity(id: $id, severity: $severity) {
    id
    severity
    severityCorrectedAt
  }
}
"""

SET_SIGNAL_GLIDE_CODE = """
mutation SetSignalGlideCode($id: String!, $glideCode: String!) {
  setSignalGlideCode(id: $id, glideCode: $glideCode) {
    id
    glideCode
  }
}
"""

UPDATE_SIGNAL_GEOPARSED_DATA = """
mutation UpdateSignalGeoparsedData($id: String!, $geoparsedData: JSON!) {
  updateSignalGeoparsedData(id: $id, geoparsedData: $geoparsedData) {
    id
  }
}
"""

UPDATE_SIGNAL_LOCATION = """
mutation UpdateSignalLocation($id: String!, $locationId: String!) {
  updateSignalLocation(id: $id, locationId: $locationId) {
    id
    generalLocation { id name level ancestorIds }
    locationCorrectedAt
  }
}
"""

# A replay job's move: clear-api writes a REPLAY location Outcome with it
# (clear-api ADR-0020). The drain uses UPDATE_SIGNAL_LOCATION: its mark writes
# the Outcome.
UPDATE_SIGNAL_LOCATION_REPLAY = """
mutation UpdateSignalLocation(
  $id: String!, $locationId: String!,
  $runKind: LocationRunKind, $pipelineVersion: String, $runId: String
) {
  updateSignalLocation(
    id: $id, locationId: $locationId,
    runKind: $runKind, pipelineVersion: $pipelineVersion, runId: $runId
  ) {
    id
    generalLocation { id name level ancestorIds }
    locationCorrectedAt
  }
}
"""

GET_SIGNAL_LOCATION = """
query SignalLocation($id: String!) {
  signal(id: $id) {
    id
    generalLocation { id name level ancestorIds }
  }
}
"""

CREATE_EVENT = """
mutation CreateEvent($input: CreateEventInput!) {
  createEvent(input: $input) {
    id
    title
    types
  }
}
"""

UPDATE_EVENT = """
mutation UpdateEvent($id: String!, $input: UpdateEventInput!) {
  updateEvent(id: $id, input: $input) {
    id
    title
  }
}
"""

CREATE_ALERT = """
mutation CreateAlert($input: CreateAlertInput!) {
  createAlert(input: $input) {
    id
    status
  }
}
"""

ESCALATE_EVENT = """
mutation EscalateEvent($eventId: String!, $userId: String!) {
  escalateEvent(eventId: $eventId, userId: $userId) {
    id
    isCrisis
    validFrom
    validTo
  }
}
"""

NOTIFY_ALERT_SUBSCRIBERS = """
mutation NotifyAlertSubscribers($input: AlertNotifyInput!) {
  notifyAlertSubscribers(input: $input)
}
"""

NOTIFY_ALERT_DIGEST = """
mutation NotifyAlertDigest($input: AlertDigestInput!) {
  notifyAlertDigest(input: $input)
}
"""

UPDATE_LOCATION_GEOMETRY = """
mutation UpdateLocationGeometry($id: String!, $geometry: GeoJSON!) {
  updateLocationGeometry(id: $id, geometry: $geometry) { id }
}
"""

UPDATE_LOCATION_POPULATION = """
mutation UpdateLocationPopulation($id: String!, $population: String!) {
  updateLocationPopulation(id: $id, population: $population) { id population }
}
"""

UPDATE_LOCATION = """
mutation UpdateLocation($id: String!, $input: UpdateLocationInput!) {
  updateLocation(id: $id, input: $input) { id pCode name }
}
"""

CREATE_LOCATION = """
mutation CreateLocation($input: CreateLocationInput!) {
  createLocation(input: $input) { id name level pCode }
}
"""

ARCHIVE_STALE_ALERTS = """
mutation ArchiveStaleAlerts($olderThanDays: Int) {
  archiveStaleAlerts(olderThanDays: $olderThanDays) { alertsArchived }
}
"""

FLUSH_ALERT_EMAILS = """
mutation FlushAlertEmails($digestThreshold: Int, $windowMinutes: Int, $maxRecipients: Int) {
  flushAlertEmails(
    digestThreshold: $digestThreshold
    windowMinutes: $windowMinutes
    maxRecipients: $maxRecipients
  ) {
    recipients
    individual
    digested
    digests
    emails
    failed
  }
}
"""

UPDATE_CRISIS_POPULATION = """
mutation UpdateCrisisPopulation($id: String!, $input: UpdateCrisisPopulationInput!) {
  updateCrisisPopulation(id: $id, input: $input) {
    id
    populationAffected
    populationInArea
  }
}
"""

SET_CRISIS_NEEDS_ANALYSIS = """
mutation SetCrisisNeedsAnalysis(
  $id: String!,
  $generalSummary: [String!]!,
  $sector: JSON!,
) {
  setCrisisNeedsAnalysis(
    id: $id,
    generalSummary: $generalSummary,
    sector: $sector,
  ) {
    id
  }
}
"""

GET_LOCATION_WITH_GEOMETRY = """
query LocationWithGeometry($id: String!) {
  location(id: $id) {
    id
    name
    level
    population
    geometry
    parent { id name level }
  }
}
"""

GET_LOCATIONS_BY_LEVEL = """
query LocationsByLevel($level: Int!) {
  locations(level: $level) {
    id
    name
    level
    pCode
    population
  }
}
"""

GET_EVENT_FOR_CRISIS = """
query EventForCrisis($id: String!) {
  event(id: $id) {
    id
    title
    description
    types
    severity
    populationAffected
    validFrom
    validTo
    originLocation { id ancestorIds name metadata { type data } }
    destinationLocation { id ancestorIds name metadata { type data } }
    generalLocation { id ancestorIds name metadata { type data } }
  }
}
"""

# ── Crisis enrichment drain (clear-api pendingCrises / markCrisisEnriched) ──
# The Dagster crisis-enrichment drain (ported from clear-pipeline's Celery
# `enrich_crisis`). pendingCrises returns bare rows (enrichmentStatus=PENDING,
# oldest-first); we pull each crisis's event ids + general location here so the
# drain can gather full events (get_event_for_crisis) and resolve the country A0
# for RAG scoping without an extra round-trip.
PENDING_CRISES = """
query PendingCrises($first: Int) {
  pendingCrises(first: $first) {
    id
    events { id }
    generalLocation { id ancestorIds }
  }
}
"""

MARK_CRISIS_ENRICHED = """
mutation MarkCrisisEnriched($id: String!) {
  markCrisisEnriched(id: $id) { id enrichmentStatus }
}
"""

GET_EVENT_WITH_SIGNALS = """
query EventWithSignals($id: String!) {
  event(id: $id) {
    id
    title
    description
    types
    severity
    casualties
    populationAffected
    signals {
      id
      title
      description
      severity
      casualties
      publishedAt
      source { id name type }
    }
  }
}
"""

GET_LOCATION_METADATA = """
query LocationMetadata($locationId: String!, $type: String) {
  locationMetadata(locationId: $locationId, type: $type) {
    id
    type
    data
    validFrom
    validTo
  }
}
"""

UPSERT_LOCATION_METADATA = """
mutation UpsertLocationMetadata($input: UpsertLocationMetadataInput!) {
  upsertLocationMetadata(input: $input) { id type data updatedAt }
}
"""

UPSERT_LOCATION_METADATA_BATCH = """
mutation UpsertLocationMetadataBatch($inputs: [UpsertLocationMetadataInput!]!) {
  upsertLocationMetadataBatch(inputs: $inputs) { id type }
}
"""

ALL_LOCATION_METADATA = """
query AllLocationMetadata($type: String!) {
  allLocationMetadata(type: $type) {
    id
    type
    data
    location { id name pCode }
  }
}
"""

GET_RECENT_ALERTS = """
query RecentAlerts {
  alerts(status: published) {
    id
    status
    event {
      id
      firstSignalCreatedAt
    }
  }
}
"""

# ─── Queries ──────────────────────────────────────────────────────────────────

GET_SIGNAL = """
query Signal($id: String!) {
  signal(id: $id) {
    id
    title
    severity
    casualties
    externalId
    publishedAt
    # Resolved location objects with the fields resolve_signal_admin2
    # needs (id / level / ancestorIds). The manual-signal pipeline uses
    # this to look up the location the user picked in the UI so
    # event_grouping_v2 can key on the correct admin-2 district instead
    # of falling through to isolated-event behaviour.
    originLocation { id name level ancestorIds }
    destinationLocation { id name level ancestorIds }
    generalLocation { id name level ancestorIds }
    # Same short-circuit rationale as CREATE_SIGNAL: if the signal is
    # already linked to an event from a prior run, group_signal
    # returns that event instead of re-clustering.
    events { id title types severity casualties populationAffected }
  }
}
"""

GET_LATEST_SIGNAL = """
query LatestSignal {
  signals {
    id
    publishedAt
  }
}
"""

GET_EVENTS = """
query Events($lastSignalSince: DateTime) {
  events(lastSignalSince: $lastSignalSince) {
    id
    title
    description
    types
    severity
    casualties
    populationAffected
    rank
    validFrom
    validTo
    firstSignalCreatedAt
    lastSignalCreatedAt
    startedAt
    originLocation { id name level ancestorIds }
    destinationLocation { id name level ancestorIds }
    generalLocation { id name level ancestorIds }
    alerts { id status }
  }
}
"""

GET_LOCATIONS = """
query Locations {
  locations {
    id
    name
    level
    pCode
    parent { id name }
  }
}
"""

GET_DATA_SOURCES = """
query DataSources {
  dataSources {
    id
    name
  }
}
"""

GET_DISASTER_TYPES = """
query DisasterTypes {
  disasterTypes {
    id
    disasterType
    disasterClass
    glideNumber
    level1
    level2
    idType
  }
}
"""


# GraphQLClientError is re-exported from providers.clear_api (ClearApiError) — see
# the header import. The shared _execute raises it on 4xx (non-retryable).


# ─── Dagster drain (clear-api #467 — durable status markers) ──────────────────

# Signals awaiting downstream processing (status = NEW), oldest-first. The
# selection mirrors CREATE_SIGNAL so the drain feeds the SAME classify→group→
# alert code the Celery path uses. Raw payload stays in S3 (rawS3Key).
_PENDING_SIGNAL_FIELDS = """
    id
    externalId
    title
    description
    severity
    casualties
    publishedAt
    url
    status
    revision
    retracted
    rawS3Key
    source { id name }
    originLocation { id name level ancestorIds }
    destinationLocation { id name level ancestorIds }
    generalLocation { id name level ancestorIds geometry pointType }
    countries { id name pCode }
    locationCorrectedAt
    events { id title types severity casualties populationAffected }
"""

PENDING_SIGNALS = f"""
query PendingSignals($first: Int, $source: String) {{
  pendingSignals(first: $first, source: $source) {{{_PENDING_SIGNAL_FIELDS}  }}
}}
"""

PENDING_RECOMPUTES = f"""
query PendingRecomputes($first: Int) {{
  pendingRecomputes(first: $first) {{{_PENDING_SIGNAL_FIELDS}  }}
}}
"""

MARK_SIGNALS_PROCESSED = """
mutation MarkSignalsProcessed(
  $items: [SignalRevisionInput!]!, $status: SignalStatus,
  $runKind: LocationRunKind, $pipelineVersion: String, $runId: String
) {
  markSignalsProcessed(
    items: $items, status: $status,
    runKind: $runKind, pipelineVersion: $pipelineVersion, runId: $runId
  )
}
"""

# For a clear-api older than the location Outcome log (clear-api ADR-0020).
MARK_SIGNALS_PROCESSED_LEGACY = """
mutation MarkSignalsProcessed($items: [SignalRevisionInput!]!, $status: SignalStatus) {
  markSignalsProcessed(items: $items, status: $status)
}
"""

# Live (non-retracted) members of an event, newest first. `rawS3Key` + locations
# let the recompute project each member exactly as first grouping did.
EVENT_MEMBERS = """
query EventMembers($eventId: String!, $first: Int) {
  eventMembers(eventId: $eventId, first: $first) {
    id
    revision
    externalId
    title
    description
    severity
    casualties
    startDate
    startDateAccuracy
    endDate
    endDateAccuracy
    magnitude
    magnitudeUnit
    actors
    countries { id name pCode }
    publishedAt
    url
    rawS3Key
    source { id name type }
    originLocation { id name level ancestorIds }
    destinationLocation { id name level ancestorIds }
    generalLocation { id name level ancestorIds }
  }
}
"""

EVENT_MEMBERS_WITH_GLIDE = EVENT_MEMBERS.replace("    casualties\n", "    casualties\n    glideCode\n")

EVENT_RECOMPUTE_STATE = """
query EventRecomputeState($id: String!) {
  event(id: $id) {
    id
    title
    description
    severity
    rank
    types
    rewriteMembersHash
    originLocation { name level }
    generalLocation { name level }
    destinationLocation { name level }
  }
}
"""

SET_EVENT_AGGREGATES = """
mutation SetEventAggregates(
  $id: String!, $input: EventAggregatesInput!, $members: [SignalRevisionInput!]!
) {
  setEventAggregates(id: $id, input: $input, members: $members) {
    id
  }
}
"""

# With the run that recomputes the event, for the Event facts log (clear-api ADR-0021).
SET_EVENT_AGGREGATES_WITH_RUN = """
mutation SetEventAggregates(
  $id: String!, $input: EventAggregatesInput!, $members: [SignalRevisionInput!]!,
  $runKind: LocationRunKind, $pipelineVersion: String, $runId: String
) {
  setEventAggregates(
    id: $id, input: $input, members: $members,
    runKind: $runKind, pipelineVersion: $pipelineVersion, runId: $runId
  ) {
    id
  }
}
"""


# ─── Pipeline run (location Outcome log) ──────────────────────────────────────
#
# clear-api keeps an append-only log of where each pipeline run placed each
# signal (clear-api ADR-0020). It writes a row on createSignal and on
# markSignalsProcessed. The pipeline says which run did the work: the run kind,
# the pipeline git SHA and the Dagster run id.

RUN_KIND_LIVE = "LIVE"
RUN_KIND_REPLAY = "REPLAY"

_run_kind: contextvars.ContextVar[str] = contextvars.ContextVar("clear_api_run_kind", default=RUN_KIND_LIVE)
_run_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("clear_api_run_id", default=None)

# False once clear-api rejects the run inputs: it is older than the Outcome
# log. The process then sends the old mutations. A restart checks again.
_run_inputs_supported = True

_RUN_INPUT_NAMES = ("runKind", "pipelineVersion", "runId", "LocationRunKind")


@contextlib.contextmanager
def pipeline_run(run_kind: str = RUN_KIND_LIVE, run_id: str | None = None) -> Iterator[None]:
    """Name the run that the signal writes inside this block belong to.

    ``run_kind`` is ``RUN_KIND_LIVE`` for the first processing of a signal and
    ``RUN_KIND_REPLAY`` for a job that re-processes signals. ``run_id`` is the
    Dagster run id; inside a nested block it defaults to the outer one."""
    kind_token = _run_kind.set(run_kind)
    id_token = _run_id.set(run_id if run_id is not None else _run_id.get())
    try:
        yield
    finally:
        _run_kind.reset(kind_token)
        _run_id.reset(id_token)


def dagster_run_id(context: Any) -> str | None:
    """The run id of a Dagster execution context; None for a test double."""
    run_id = getattr(getattr(context, "run", None), "run_id", None)
    return run_id if isinstance(run_id, str) else None


def pipeline_version() -> str | None:
    """The git SHA of the running pipeline (``PIPELINE_VERSION``, set when the
    image is built); None on a machine that does not set it."""
    return os.environ.get("PIPELINE_VERSION", "").strip() or None


def _run_fields() -> dict[str, str]:
    """``pipelineVersion`` and ``runId`` of the current run, without empty values."""
    fields = {"pipelineVersion": pipeline_version(), "runId": _run_id.get()}
    return {k: v for k, v in fields.items() if v}


def _rejects_run_inputs(exc: Exception) -> bool:
    """True when clear-api refused a request because it does not know the run
    inputs (it is older than the Outcome log). The refusal is a 400 for an
    unknown argument or type (``ClearApiError``), or a 200 with a GraphQL
    error for an unknown input field (``GraphQLErrors``)."""
    text = str(exc)
    unknown = ("Unknown argument", "Unknown type", "is not defined by type")
    return any(m in text for m in unknown) and any(name in text for name in _RUN_INPUT_NAMES)


def _execute_with_run(
    query: str, variables: dict, legacy_query: str, legacy_variables: dict, *, marked: bool = False,
) -> dict[str, Any]:
    """Send ``query`` with the run inputs. If clear-api does not know them yet,
    send ``legacy_query`` instead, now and for the rest of the process, so a
    pipeline deployed before clear-api keeps draining. ``marked``: the query
    selects a decided-field marker, which has its own fallback."""
    global _run_inputs_supported
    execute = _execute_marked if marked else _execute
    if _run_inputs_supported:
        try:
            return execute(query, variables)
        except (ClearApiError, GraphQLErrors) as exc:
            if not _rejects_run_inputs(exc):
                raise
            _run_inputs_supported = False
            logger.warning(
                "clear-api does not accept the location Outcome run inputs yet; "
                "sending signal writes without them until restart"
            )
    return execute(legacy_query, legacy_variables)


_country_location_supported = True

_COUNTRY_LOCATION_UNKNOWN = re.compile(r'Field \\?"countryLocationId\\?" is not defined by type')


def _rejects_country_location(exc: Exception) -> bool:
    return bool(_COUNTRY_LOCATION_UNKNOWN.search(str(exc)))


_media_supported = True

_MEDIA_UNKNOWN = re.compile(r'Field \\?"media\\?" is not defined by type')


def _rejects_media(exc: Exception) -> bool:
    return bool(_MEDIA_UNKNOWN.search(str(exc)))


def _create_signal(query: str, input_data: dict) -> dict:
    global _country_location_supported, _media_supported
    if "countryLocationId" in input_data and not _country_location_supported:
        input_data = {k: v for k, v in input_data.items() if k != "countryLocationId"}
    if "media" in input_data and not _media_supported:
        input_data = {k: v for k, v in input_data.items() if k != "media"}
    with_run = {**input_data, **_run_fields()}
    try:
        result = _execute_with_run(query, {"input": with_run}, query, {"input": input_data})
    except (ClearApiError, GraphQLErrors) as exc:
        if "countryLocationId" in input_data and _rejects_country_location(exc):
            _country_location_supported = False
            logger.warning(
                "clear-api does not accept Signal countryLocationId yet (#2236); "
                "creating signals without it until restart"
            )
            return _create_signal(query, input_data)
        if "media" in input_data and _rejects_media(exc):
            _media_supported = False
            logger.warning(
                "clear-api does not accept Signal media yet (#1979); "
                "creating signals without it until restart"
            )
            return _create_signal(query, input_data)
        raise
    return result["createSignal"]


# ─── Public API ───────────────────────────────────────────────────────────────


def create_signal(input_data: dict) -> dict:
    return _create_signal(CREATE_SIGNAL, input_data)


def create_signal_for_sync(input_data: dict) -> dict:
    """gx's get-or-create: also returns ``contentHash``/``retracted`` so the
    caller can tell an existing, out-of-date row from the one it sent."""
    return _create_signal(CREATE_SIGNAL_FOR_SYNC, input_data)


def update_signal_content(input_data: dict) -> dict:
    """Apply an in-place revision or retraction to an existing signal, keyed by
    ``(sourceId, externalId)``. A no-op resend returns the row untouched.
    Raises ``ClearApiNotFound`` when no such signal exists."""
    result = _execute(UPDATE_SIGNAL_CONTENT, {"input": input_data})
    return result["updateSignalContent"]


def pending_signals(first: int = 100, source: str | None = None) -> list[dict]:
    """Signals awaiting downstream processing (status = NEW), oldest-first — the
    Dagster event-driven drain (clear-api #467). ``source`` filters by DataSource
    name (e.g. "dataminr"). Returns [] when nothing is pending."""
    variables: dict = {"first": first}
    if source is not None:
        variables["source"] = source
    result = _execute(PENDING_SIGNALS, variables)
    return result["pendingSignals"]


# False once clear-api refuses `relevance` on SignalRevisionInput: it is older
# than #1612. The marks then go without it (the Signals keep a null relevance)
# instead of failing, which would leave the batch NEW after grouping ran and
# re-group it on every drain. A restart checks again.
# TODO(#1612): remove this fallback once prod clear-api has the field.
_relevance_supported = True

# graphql-js's refusal of an unknown input field, escaped (`\"` inside a 400
# body) or not. clear-api's own range refusal names relevance too and must
# still fail the call.
_RELEVANCE_UNKNOWN = re.compile(r'Field \\?"relevance\\?" is not defined by type')


def _rejects_relevance(exc: Exception) -> bool:
    return bool(_RELEVANCE_UNKNOWN.search(str(exc)))


def mark_signals_processed(items: list[dict], status: str = "PROCESSED") -> int:
    """Mark signals done for the drain — PROCESSED (default) or FAILED.
    ``items`` are ``{"id", "revision"}`` as fetched, plus the ``relevance``
    this run's classification gave when there was one (#1612): a row whose
    revision moved since (revised or retracted meanwhile) is left for the next
    run, relevance included. Returns the number of rows updated. Sends the run
    named by ``pipeline_run``."""
    global _relevance_supported
    if not items:
        return 0
    with_relevance = any("relevance" in item for item in items)
    if with_relevance and _relevance_supported:
        try:
            return _mark_signals(items, status)
        except (ClearApiError, GraphQLErrors) as exc:
            if not _rejects_relevance(exc):
                raise
            _relevance_supported = False
            logger.warning(
                "clear-api does not accept Signal relevance yet (#1612); "
                "marking signals without it until restart"
            )
    if with_relevance:
        items = [{k: v for k, v in item.items() if k != "relevance"} for item in items]
    return _mark_signals(items, status)


def _mark_signals(items: list[dict], status: str) -> int:
    legacy = {"items": items, "status": status}
    # clear-api logs where this run left each signal (see ``pipeline_run``).
    variables = {**legacy, "runKind": _run_kind.get(), **_run_fields()}
    result = _execute_with_run(MARK_SIGNALS_PROCESSED, variables, MARK_SIGNALS_PROCESSED_LEGACY, legacy)
    return result["markSignalsProcessed"]


def pending_recomputes(first: int = 100) -> list[dict]:
    """Signals whose events must be recomputed: changed after grouping
    (NEEDS_RECOMPUTE), or NEW but already linked. Oldest first."""
    result = _execute(PENDING_RECOMPUTES, {"first": first})
    return result["pendingRecomputes"]


def event_members(
    event_id: str, first: int | None = None, *, with_glide: bool = False,
) -> list[dict]:
    """Live members of an event, newest first; ``first`` bounds the count.
    ``with_glide`` also selects each member's ``glideCode`` (needs a clear-api
    that has the field)."""
    variables: dict = {"eventId": event_id}
    if first is not None:
        variables["first"] = first
    result = _execute(EVENT_MEMBERS_WITH_GLIDE if with_glide else EVENT_MEMBERS, variables)
    return result["eventMembers"]


def get_event_recompute_state(event_id: str) -> dict | None:
    """The event fields a recompute keeps or compares (text, severity, rank,
    types, location name, ``rewriteMembersHash``)."""
    result = _execute(EVENT_RECOMPUTE_STATE, {"id": event_id})
    return result.get("event")


def set_event_aggregates(event_id: str, input_data: dict, members: list[dict]) -> dict:
    """Absolute write of an event's aggregates. Absent keys are left unchanged;
    explicit None clears the field. ``members`` are the live members the values
    were computed from: if they changed since, nothing is written and
    ``ClearApiStaleMembers`` is raised (a newer recompute supersedes this one)."""
    snapshot = [{"id": m["id"], "revision": m["revision"]} for m in members]
    legacy = {"id": event_id, "input": input_data, "members": snapshot}
    # clear-api logs the facts this run gave the event (see ``pipeline_run``).
    variables = {**legacy, "runKind": _run_kind.get(), **_run_fields()}
    result = _execute_facts_with_run(SET_EVENT_AGGREGATES_WITH_RUN, variables, SET_EVENT_AGGREGATES, legacy)
    return result["setEventAggregates"]


def get_signal(signal_id: str) -> dict | None:
    """Fetch an existing signal with its resolved origin/general/destination
    locations. Used by the manual-signal pipeline path where the signal
    is created API-side (with the location the user picked in the UI)
    before the Celery task runs — event_grouping_v2 needs the location
    to key on the admin-2 district."""
    result = _execute(GET_SIGNAL, {"id": signal_id})
    return result.get("signal")


# ─── Decided fields (clear-api ADR-0024) ─────────────────────────────────────
#
# A person can decide a Signal's severity or location. clear-api then refuses a
# pipeline write over it: the call succeeds and returns the kept value with
# ``severityCorrectedAt`` / ``locationCorrectedAt`` set. A refusal is not an
# error and is never retried; it is counted, so each run shows what a replay
# tried to change.

_DECIDED_MARKERS = ("severityCorrectedAt", "locationCorrectedAt")

# Refused writes since the last reset, by field. The drain resets it at the
# start of each run and reports it in the run metadata.
_REFUSED: dict[str, int] = {"severity": 0, "location": 0}


def _count_refused(field: str) -> None:
    _REFUSED[field] += 1


def refused_writes_snapshot() -> dict[str, int]:
    """Pipeline writes clear-api refused because a person decided the field."""
    return dict(_REFUSED)


def reset_refused_writes() -> None:
    for field in _REFUSED:
        _REFUSED[field] = 0


# Flipped off for the process when clear-api does not have the marker fields
# yet (a clear-api without #585), so a pipeline deployed first keeps draining.
_decided_markers_supported = True


def _without_markers(query: str) -> str:
    return "\n".join(line for line in query.splitlines() if line.strip() not in _DECIDED_MARKERS)


def _rejects_markers(exc: Exception) -> bool:
    text = str(exc)
    return "Cannot query field" in text and any(m in text for m in _DECIDED_MARKERS)


def _execute_marked(query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
    """``_execute`` for a write that selects a decided-field marker. If clear-api
    does not know the marker yet, send the query without it, now and for the
    rest of the process. clear-api validates the selection before it writes, so
    the second send never writes twice."""
    global _decided_markers_supported
    if _decided_markers_supported:
        try:
            return _execute(query, variables)
        except (ClearApiError, GraphQLErrors) as exc:
            if not _rejects_markers(exc):
                raise
            _decided_markers_supported = False
            logger.warning(
                "clear-api does not expose the decided-field markers yet; "
                "sending severity and location writes without them until restart"
            )
    return _execute(_without_markers(query), variables)


def update_signal_severity(signal_id: str, severity: int) -> dict:
    """Update a signal's severity score (1-5). Returns ``{id, severity,
    severityCorrectedAt}``. When a person decided the severity, clear-api keeps
    it: ``severity`` is the kept value and ``severityCorrectedAt`` is set."""
    result = _execute_marked(UPDATE_SIGNAL_SEVERITY, {"id": signal_id, "severity": severity})
    written = result["updateSignalSeverity"]
    if written.get("severityCorrectedAt"):
        _count_refused("severity")
    return written


def set_signal_glide_code(signal_id: str, glide_code: str) -> dict:
    """Record the glide code grouping used for a signal (overwrites)."""
    result = _execute(SET_SIGNAL_GLIDE_CODE, {"id": signal_id, "glideCode": glide_code})
    return result["setSignalGlideCode"]


def update_signal_geoparsed_data(signal_id: str, geoparsed_data: dict) -> dict:
    """Attach the geoparser's structured result to an existing signal.
    Used by the manual-signal pipeline path, where the signal is created
    before the geoparser has run."""
    result = _execute(
        UPDATE_SIGNAL_GEOPARSED_DATA,
        {"id": signal_id, "geoparsedData": geoparsed_data},
    )
    return result["updateSignalGeoparsedData"]


def update_signal_location(signal_id: str, location_id: str) -> dict:
    """Set an existing signal's `generalLocation`; returns ``{id,
    generalLocation}`` with the location in the same shape ``pendingSignals``
    selects, so the drain can patch its row and group on the new district.
    Used by the drain for push feeds that arrive without a location
    (``LocatingSource``), and by replay jobs that move a signal without the
    drain. Inside ``pipeline_run(RUN_KIND_REPLAY)`` the move tells clear-api
    that it is a replay, so clear-api logs it.

    When a person decided the location, clear-api keeps it: the result holds
    the kept ``generalLocation`` and ``locationCorrectedAt`` is set. That is
    counted as a refused write (``refused_writes_snapshot``)."""
    legacy = {"id": signal_id, "locationId": location_id}
    if _run_kind.get() == RUN_KIND_REPLAY:
        variables = {**legacy, "runKind": RUN_KIND_REPLAY, **_run_fields()}
        result = _execute_with_run(
            UPDATE_SIGNAL_LOCATION_REPLAY, variables, UPDATE_SIGNAL_LOCATION, legacy, marked=True,
        )
    else:
        result = _execute_marked(UPDATE_SIGNAL_LOCATION, legacy)
    moved = result["updateSignalLocation"]
    if moved.get("locationCorrectedAt"):
        _count_refused("location")
    return moved


RECORD_UNRESOLVED_PLACE_NAME = """
mutation RecordUnresolvedPlaceName($input: RecordUnresolvedPlaceNameInput!) {
  recordUnresolvedPlaceName(input: $input) {
    id
    status
    signalCount
  }
}
"""

# Flipped off for the process when clear-api does not have the mutation yet
# (a clear-api without #1307), so each miss isn't paid for with a failed call.
_record_unresolved_supported = True

# Seconds. The record is a side note to the drain: it must not hold a signal up.
_RECORD_UNRESOLVED_TIMEOUT = 10


def record_unresolved_place_name(
    *,
    signal_id: str,
    name: str,
    country_code: str,
    area_location_id: str,
    name_ar: str | None = None,
    reason: str = "NO_MATCH",
    seen_at: str | None = None,
) -> dict | None:
    """Record a place name that geocoding could not place inside the signal's
    area, in clear-api's unresolved place-name queue. clear-api counts a
    signal once per row, so a repeat is harmless.

    ``reason`` is ``NO_MATCH`` or ``OUTSIDE_AREA``. ``seen_at`` (ISO-8601) is
    for a backfill; omitted, clear-api uses now.

    Returns ``{id, status, signalCount}``, or None once clear-api is known
    not to have the mutation. One attempt with a short timeout; any other
    failure raises, and the caller decides (the drain logs and carries on).
    """
    global _record_unresolved_supported
    if not _record_unresolved_supported:
        return None
    payload: dict = {
        "signalId": signal_id,
        "name": name,
        "countryCode": country_code.upper(),
        "areaLocationId": area_location_id,
        "reason": reason,
    }
    if name_ar:
        payload["nameAr"] = name_ar
    if seen_at:
        payload["seenAt"] = seen_at
    try:
        data = _execute(
            RECORD_UNRESOLVED_PLACE_NAME,
            {"input": payload},
            retries=1,
            timeout=_RECORD_UNRESOLVED_TIMEOUT,
        )
    except ClearApiError as exc:
        text = str(exc)
        unknown = any(m in text for m in ("Cannot query field", "Unknown type", "Unknown argument"))
        if not (unknown and "ecordUnresolvedPlaceName" in text):
            raise
        _record_unresolved_supported = False
        logger.warning(
            "clear-api has no recordUnresolvedPlaceName — deploy clear-api #1307; "
            "geocode misses are not recorded for this process"
        )
        return None
    return data["recordUnresolvedPlaceName"]


def _missing_operation(exc: ClearApiError, operation: str) -> bool:
    """True when clear-api refused a request because it has no ``operation``
    yet (an older clear-api): the pipeline may deploy before clear-api."""
    text = str(exc)
    return operation[1:] in text and any(
        m in text for m in ("Cannot query field", "Unknown type", "Unknown argument")
    )


FILE_LOCATION_CHALLENGE_FROM_PIPELINE = """
mutation FileSignalLocationChallengeFromPipeline($input: FileSignalLocationChallengeFromPipelineInput!) {
  fileSignalLocationChallengeFromPipeline(input: $input) { id status teamId }
}
"""

# Flipped off for the process when clear-api does not have the mutation yet.
_file_challenge_supported = True


def file_signal_location_challenge_from_pipeline(
    *, signal_id: str, proposed_lat: float, proposed_lng: float,
    proposed_name: str | None = None, note: str | None = None,
) -> dict | None:
    """File a Location challenge from the pipeline (origin PIPELINE): the
    signal stays where it is and the proposed point is the place its text
    names in another state (D-0283). clear-api assigns the team of the
    proposed place, and returns the open challenge instead of filing a
    second one, so a re-drain is harmless.

    Returns ``{id, status, teamId}``, or None once clear-api is known not to
    have the mutation. One attempt with a short timeout; any other failure
    raises, and the caller decides (the drain logs and carries on)."""
    global _file_challenge_supported
    if not _file_challenge_supported:
        return None
    payload: dict = {"signalId": signal_id, "proposedLat": proposed_lat, "proposedLng": proposed_lng}
    if proposed_name:
        payload["proposedName"] = proposed_name
    if note:
        payload["note"] = note
    try:
        data = _execute(FILE_LOCATION_CHALLENGE_FROM_PIPELINE, {"input": payload},
                        retries=1, timeout=_RECORD_UNRESOLVED_TIMEOUT)
    except ClearApiError as exc:
        if not _missing_operation(exc, "fileSignalLocationChallengeFromPipeline"):
            raise
        _file_challenge_supported = False
        logger.warning("clear-api has no fileSignalLocationChallengeFromPipeline — deploy clear-api #1653; "
                       "Location challenges are not filed for this process")
        return None
    return data["fileSignalLocationChallengeFromPipeline"]


SET_SIGNAL_OTHER_SITES = """
mutation SetSignalOtherSites($signalId: String!, $sites: [SignalSiteInput!]!) {
  setSignalOtherSites(signalId: $signalId, sites: $sites) { id }
}
"""

# Flipped off for the process when clear-api does not have the mutation yet.
_set_other_sites_supported = True


def set_signal_other_sites(*, signal_id: str, sites: list[dict]) -> bool:
    """Store the other sites of a signal (clear-api ADR-0025): ``sites`` is a
    list of ``{"locationId", "name"}``. clear-api replaces the signal's whole
    set, so a replay gives the same set and an empty list clears it.

    Returns False once clear-api is known not to have the mutation (the
    pipeline may deploy first), else True. Any other failure raises."""
    global _set_other_sites_supported
    if not _set_other_sites_supported:
        return False
    try:
        _execute(SET_SIGNAL_OTHER_SITES, {"signalId": signal_id, "sites": sites},
                 retries=1, timeout=_RECORD_UNRESOLVED_TIMEOUT)
    except ClearApiError as exc:
        if not _missing_operation(exc, "setSignalOtherSites") and "SignalSiteInput" not in str(exc):
            raise
        _set_other_sites_supported = False
        logger.warning("clear-api has no setSignalOtherSites — deploy clear-api #1690; "
                       "other sites are not stored for this process")
        return False
    return True


# The place-name backfill (clear_pipeline.backfill.place_names). clear-api has
# no signal query with a date or a source filter, so the backfill lists every
# signal inside a country with few fields, filters them itself, and reads each
# candidate in full.
SIGNALS_IN_LOCATION = """
query BackfillSignalsInLocation($locationId: String!) {
  signalsByLocation(locationId: $locationId) {
    id
    publishedAt
    retracted
    locationCorrectedAt
    source { name }
    originLocation { id }
    destinationLocation { id }
    generalLocation { id name level }
  }
}
"""

SIGNAL_FOR_RELOCATE = """
query BackfillSignal($id: String!) {
  signal(id: $id) {
    id
    externalId
    title
    description
    publishedAt
    url
    rawS3Key
    retracted
    locationCorrectedAt
    locationChallenge { id }
    source { id name }
    originLocation { id name level ancestorIds }
    destinationLocation { id name level ancestorIds }
    generalLocation { id name level ancestorIds geometry pointType }
    countries { id name pCode }
  }
}
"""

# Seconds. One answer holds every signal of a country.
_SIGNALS_IN_LOCATION_TIMEOUT = 600


def signals_in_location(location_id: str) -> list[dict]:
    """Every signal whose location is ``location_id`` or inside it, with the
    few fields a caller needs to choose among them."""
    data = _execute(
        SIGNALS_IN_LOCATION, {"locationId": location_id}, timeout=_SIGNALS_IN_LOCATION_TIMEOUT,
    )
    return data.get("signalsByLocation") or []


def get_signal_for_relocate(signal_id: str) -> dict | None:
    """One signal as it is now, with what a re-locate reads before it writes:
    the text, the three locations, ``locationCorrectedAt`` (a person corrected
    the location) and the open Location challenge."""
    return _execute(SIGNAL_FOR_RELOCATE, {"id": signal_id}).get("signal")


def get_signal_location(signal_id: str) -> dict | None:
    """A signal's `generalLocation` as clear-api holds it now, in the shape
    ``update_signal_location`` returns (``{id, name, level, ancestorIds}``),
    or None. For the drain, after a write that can move the signal on the
    server (a geocode miss recorded on a name that is resolved already)."""
    data = _execute(GET_SIGNAL_LOCATION, {"id": signal_id}, retries=1, timeout=_RECORD_UNRESOLVED_TIMEOUT)
    return (data.get("signal") or {}).get("generalLocation")


# False once clear-api rejects the run inputs on the event mutations: it is
# older than the grouping log. Kept apart from ``_run_inputs_supported``, so a
# clear-api that knows the Outcome log and not the grouping log still gets
# the run inputs on signal writes. A restart checks again.
_event_run_inputs_supported = True


def _execute_event_with_run(query: str, variables: dict, input_data: dict, **kwargs: Any) -> dict[str, Any]:
    """Send an event mutation with the run named by ``pipeline_run`` in its
    input, so clear-api logs each new signal link with the run that made it
    (the grouping log, clear-api ADR-0021). If clear-api does not know the
    run inputs yet, send the input without them, now and for the rest of the
    process. clear-api refuses an unknown input field before it writes, so
    the second send never makes a second event."""
    global _event_run_inputs_supported
    if _event_run_inputs_supported:
        with_run = {**input_data, "runKind": _run_kind.get(), **_run_fields()}
        try:
            return _execute(query, {**variables, "input": with_run}, **kwargs)
        except (ClearApiError, GraphQLErrors) as exc:
            if not _rejects_run_inputs(exc):
                raise
            _event_run_inputs_supported = False
            logger.warning(
                "clear-api does not accept the grouping log run inputs yet; "
                "sending event writes without them until restart"
            )
    return _execute(query, {**variables, "input": input_data}, **kwargs)


# False once clear-api rejects the run inputs on ``createAlert`` or
# ``setEventAggregates``: it is older than the Event facts log. One flag for
# both, because one clear-api release added both. A restart checks again.
_facts_run_inputs_supported = True


def _execute_facts_with_run(query: str, variables: dict, legacy_query: str, legacy_variables: dict) -> dict[str, Any]:
    """Send ``query`` with the run named by ``pipeline_run``, for the Event
    facts log and the run kind of an alert (clear-api ADR-0021). If clear-api
    does not know the run inputs yet, send ``legacy_query`` instead, now and
    for the rest of the process. clear-api refuses an unknown argument or
    input field before it writes, so the second send never writes twice."""
    global _facts_run_inputs_supported
    if _facts_run_inputs_supported:
        try:
            return _execute(query, variables)
        except (ClearApiError, GraphQLErrors) as exc:
            if not _rejects_run_inputs(exc):
                raise
            _facts_run_inputs_supported = False
            logger.warning(
                "clear-api does not accept the Event facts log run inputs yet; "
                "sending alert and aggregate writes without them until restart"
            )
    return _execute(legacy_query, legacy_variables)


def create_event(input_data: dict) -> dict:
    # retries=1: createEvent has no idempotency key (unlike createSignal's
    # (sourceId, externalId)), so a retry after a timeout that actually committed
    # would mint a duplicate event. Fail fast instead — the drain re-processes the
    # signal on the next run, and group_signal's "already linked" short-circuit
    # dedups once the link is visible.
    result = _execute_event_with_run(CREATE_EVENT, {}, input_data, retries=1)
    return result["createEvent"]


def update_event(event_id: str, input_data: dict) -> dict:
    result = _execute_event_with_run(UPDATE_EVENT, {"id": event_id}, input_data)
    return result["updateEvent"]


def escalate_event(event_id: str, user_id: str) -> dict:
    """Escalate an event to an alert and record the user escalation."""
    result = _execute(ESCALATE_EVENT, {"eventId": event_id, "userId": user_id})
    return result["escalateEvent"]


def create_alert(input_data: dict) -> dict | None:
    # `createAlert` returns null (no error) when the event's types are all
    # NRC-irrelevant — callers treat None as "no alert raised", not a failure.
    # clear-api records the kind of run that raises the alert: an alert from a
    # replay is not part of the metric history (clear-api ADR-0021).
    with_run = {**input_data, "runKind": _run_kind.get(), **_run_fields()}
    result = _execute_facts_with_run(CREATE_ALERT, {"input": with_run}, CREATE_ALERT, {"input": input_data})
    return result["createAlert"]


def notify_alert_subscribers(alert_id: str) -> int:
    """Notify immediate subscribers of an alert. Returns notification count."""
    result = _execute(NOTIFY_ALERT_SUBSCRIBERS, {"input": {"alertId": alert_id}})
    return result["notifyAlertSubscribers"]


def notify_alert_digest(alert_ids: list[str], frequency: str) -> int:
    """Send digest notifications for alerts. Returns notification count."""
    result = _execute(NOTIFY_ALERT_DIGEST, {"input": {"alertIds": alert_ids, "frequency": frequency}})
    return result["notifyAlertDigest"]


def get_published_alerts() -> list[dict]:
    """Get all published alerts."""
    result = _execute(GET_RECENT_ALERTS)
    return result.get("alerts", [])


def get_latest_signal_timestamp() -> str | None:
    """Get the publishedAt of the most recent signal, or None if no signals exist."""
    result = _execute(GET_LATEST_SIGNAL)
    signals = result.get("signals", [])
    if not signals:
        return None
    # Find the most recent by publishedAt
    return max(signals, key=lambda s: s["publishedAt"])["publishedAt"]


def get_events(last_signal_since: str | None = None) -> list[dict]:
    """Active events. Pass ``last_signal_since`` (ISO-8601) to have clear-api
    return ONLY events whose newest signal is at/after that instant — bounding
    the fetch server-side instead of pulling the whole (growing) events table.
    Omitted → the full feed (back-compat)."""
    result = _execute(GET_EVENTS, {"lastSignalSince": last_signal_since})
    return result.get("events", [])


def get_locations() -> list[dict]:
    result = _execute(GET_LOCATIONS)
    return result.get("locations", [])


def get_location_parents() -> dict[str, str | None]:
    """Map every ``locations.id`` to its immediate parent id (``None`` at the
    root). Used to de-nest a multi-location analysis frame — dropping a location
    that is a descendant of another location the frame also lists — so summing
    per-location aggregated buckets doesn't double-count a subtree (ADR-0007)."""
    return {
        loc["id"]: (loc.get("parent") or {}).get("id")
        for loc in get_locations()
        if loc.get("id")
    }


def get_data_sources() -> list[dict]:
    result = _execute(GET_DATA_SOURCES)
    return result.get("dataSources", [])


def get_disaster_types() -> list[dict]:
    result = _execute(GET_DISASTER_TYPES)
    return result.get("disasterTypes", [])


_source_id_cache: dict[str, str] = {}


def get_source_id_by_name(name: str) -> str:
    """Resolve a clear-api ``DataSource`` id by name (cached per process).

    Raises if the source row is absent — every connector's ingest depends on
    the matching ``data_sources`` row existing (same contract the Celery
    ``_get_<source>_source_id`` helpers enforced)."""
    cached = _source_id_cache.get(name)
    if cached is not None:
        return cached
    for src in get_data_sources():
        if src["name"] == name:
            _source_id_cache[name] = src["id"]
            return src["id"]
    raise RuntimeError(
        f"Data source '{name}' not found in CLEAR API. "
        "Ensure it exists in the data_sources table."
    )


def get_dataminr_source_id() -> str:
    """Find the dataminr data source ID from the CLEAR API."""
    return get_source_id_by_name(os.environ.get("DATAMINR_SOURCE_NAME", "dataminr"))


# ─── Population / Geometry helpers ────────────────────────────────────────────


LOCATION_PLACEMENT = """
query LocationPlacement($lat: Float!, $lng: Float!) {
  locationPlacement(lat: $lat, lng: $lng) {
    id
    name
    level
    ancestorIds
  }
}
"""


def location_placement(lat: float, lng: float) -> dict | None:
    """The existing admin area a point falls in (district, else state, else
    country), as clear-api's PostGIS lookup places it: ``{id, name, level,
    ancestorIds}`` with ancestors nearest first. None outside every area CLEAR
    covers. Read-only."""
    result = _execute(LOCATION_PLACEMENT, {"lat": lat, "lng": lng})
    return result.get("locationPlacement")


def get_location_with_geometry(location_id: str) -> dict | None:
    result = _execute(GET_LOCATION_WITH_GEOMETRY, {"id": location_id})
    return result.get("location")


def update_location_geometry(location_id: str, geometry: dict) -> dict:
    result = _execute(
        UPDATE_LOCATION_GEOMETRY,
        {"id": location_id, "geometry": geometry},
    )
    return result["updateLocationGeometry"]


def update_location_population(location_id: str, population: int) -> dict:
    result = _execute(
        UPDATE_LOCATION_POPULATION,
        {"id": location_id, "population": str(population)},
    )
    return result["updateLocationPopulation"]


def update_location(location_id: str, **fields) -> dict:
    """Update a location's scalar fields (pCode, name, geoId, osmId, level, parentId).
    Only fields passed are changed."""
    result = _execute(
        UPDATE_LOCATION,
        {"id": location_id, "input": fields},
    )
    return result["updateLocation"]


def create_location(name: str, level: int, **fields) -> dict:
    """Create a new location (geometry defaults to POINT(0 0); set via
    update_location_geometry afterwards)."""
    payload = {"name": name, "level": level, **fields}
    result = _execute(CREATE_LOCATION, {"input": payload})
    return result["createLocation"]


def archive_stale_alerts(older_than_days: int = 14) -> int:
    """Archive alerts whose event.lastSignalCreatedAt is older than N days.
    Returns the number of rows affected."""
    result = _execute(ARCHIVE_STALE_ALERTS, {"olderThanDays": older_than_days})
    return int(result["archiveStaleAlerts"]["alertsArchived"])


def flush_alert_emails(
    *,
    digest_threshold: int | None = None,
    window_minutes: int | None = None,
    max_recipients: int | None = None,
) -> dict:
    """Send the alert emails ``createAlert`` queued, batching per recipient.

    clear-api decides individual-vs-digest, because it is the side that knows
    each recipient's load for the window; this is only the cadence. Returns the
    counts it reports (``recipients``, ``individual``, ``digested``, ``digests``,
    ``emails``, ``failed``).

    The keyword arguments override clear-api's configured defaults and are meant
    for testing or for throttling an incident — normal runs pass none, so the
    policy lives in one place (clear-api's ``ALERT_EMAIL_*`` env).
    """
    result = _execute(
        FLUSH_ALERT_EMAILS,
        {
            "digestThreshold": digest_threshold,
            "windowMinutes": window_minutes,
            "maxRecipients": max_recipients,
        },
    )
    return result["flushAlertEmails"]


def set_crisis_needs_analysis(
    crisis_id: str,
    *,
    general_summary: list[str],
    sector: dict,
) -> dict:
    """Merge an LLM-generated SAF needs analysis into the crisis's `needs`
    JSONB. Server-side JSONB `||` merge overwrites `generalSummary` and
    `sector` keys only — other keys on `needs` stay intact.

    `general_summary` is the 4-bullet array produced by the
    `CrisisNeedsAnalysis` Pydantic model; the GraphQL mutation accepts
    `[String!]!`."""
    result = _execute(
        SET_CRISIS_NEEDS_ANALYSIS,
        {
            "id": crisis_id,
            "generalSummary": general_summary,
            "sector": sector,
        },
    )
    return result["setCrisisNeedsAnalysis"]


def update_crisis_population(
    crisis_id: str,
    population_affected: int | None = None,
    population_in_area: int | None = None,
    title: str | None = None,
    summary: str | None = None,
    scenarios: dict | None = None,
) -> dict:
    input_data: dict = {}
    if population_affected is not None:
        input_data["populationAffected"] = str(population_affected)
    if population_in_area is not None:
        input_data["populationInArea"] = str(population_in_area)
    if title is not None:
        input_data["title"] = title
    if summary is not None:
        input_data["summary"] = summary
    if scenarios is not None:
        input_data["scenarios"] = scenarios
    result = _execute(
        UPDATE_CRISIS_POPULATION,
        {"id": crisis_id, "input": input_data},
    )
    return result["updateCrisisPopulation"]


def get_event_for_crisis(event_id: str) -> dict | None:
    result = _execute(GET_EVENT_FOR_CRISIS, {"id": event_id})
    return result.get("event")


def pending_crises(first: int = 100) -> list[dict]:
    """Crises awaiting enrichment (enrichmentStatus = PENDING), oldest-first — the
    Dagster crisis-enrichment drain. Each row carries its event ids + general
    location so the drain can gather events and scope RAG. Returns [] when nothing
    is pending. Admin/pipeline only."""
    result = _execute(PENDING_CRISES, {"first": first})
    return result["pendingCrises"]


def mark_crisis_enriched(crisis_id: str) -> dict:
    """Flip a crisis PENDING → ENRICHED once its narrative/scenarios/needs are
    current — the drain-completion signal. Idempotent. Admin/pipeline only."""
    result = _execute(MARK_CRISIS_ENRICHED, {"id": crisis_id})
    return result["markCrisisEnriched"]


def get_event_with_signals(event_id: str) -> dict | None:
    """Fetch an event plus all its linked signals. Used by the rewrite pass
    of the new grouping algorithm."""
    result = _execute(GET_EVENT_WITH_SIGNALS, {"id": event_id})
    return result.get("event")


def get_location_metadata(location_id: str, type_: str | None = None) -> list[dict]:
    """Return all locationMetadata rows for a location, optionally filtered by type."""
    variables: dict = {"locationId": location_id}
    if type_ is not None:
        variables["type"] = type_
    result = _execute(GET_LOCATION_METADATA, variables)
    return result.get("locationMetadata", []) or []


def upsert_location_metadata(location_id: str, type_: str, data: dict) -> dict:
    """Create or update a location's metadata entry for a given type."""
    result = _execute(
        UPSERT_LOCATION_METADATA,
        {"input": {"locationId": location_id, "type": type_, "data": data}},
    )
    return result["upsertLocationMetadata"]


def get_all_location_metadata(type_: str) -> list[dict]:
    """Return every locationMetadata row of a given type across all locations."""
    result = _execute(ALL_LOCATION_METADATA, {"type": type_})
    return result.get("allLocationMetadata", []) or []


# ─── Geoparser L4 promotion ────────────────────────────────────────────────

FIND_OR_CREATE_LANDMARK_L4 = """
mutation FindOrCreateLandmarkL4($input: FindOrCreateLandmarkL4Input!) {
  findOrCreateLandmarkL4(input: $input) {
    locationId
    reused
    pointType
    abortedReason
  }
}
"""


def find_or_create_landmark_l4(
    *,
    name: str,
    lat: float,
    lng: float,
    kind: str,
    source_lat: float | None = None,
    source_lng: float | None = None,
) -> dict:
    """Promote a geoparsed candidate into a reusable L4 location.

    Returns the resolver result:
      { locationId: str|None, reused: bool, pointType: str|None,
        abortedReason: "different_a2"|None }

    When abortedReason is set, the caller should fall back to source coords
    (no L4 promotion) — the candidate's A2 didn't match the source's A2 and
    promoting would mis-attribute the signal.
    """
    payload: dict = {
        "name": name,
        "lat": lat,
        "lng": lng,
        "kind": kind,
    }
    if source_lat is not None:
        payload["sourceLat"] = source_lat
    if source_lng is not None:
        payload["sourceLng"] = source_lng
    result = _execute(FIND_OR_CREATE_LANDMARK_L4, {"input": payload})
    return result["findOrCreateLandmarkL4"]


RESOLVE_GAZETTEER_LOCATION = """
query ResolveGazetteerLocation($name: String!, $countryCode: String, $minSimilarity: Float) {
  resolveGazetteerLocation(name: $name, countryCode: $countryCode, minSimilarity: $minSimilarity) {
    geonamesId
    name
    latitude
    longitude
    featureClass
    featureCode
    countryCode
    population
    score
    exact
  }
}
"""

RESOLVE_GAZETTEER_LOCATION_WITHIN = RESOLVE_GAZETTEER_LOCATION.replace(
    "$minSimilarity: Float)", "$minSimilarity: Float, $withinLocationId: String)"
).replace(
    "minSimilarity: $minSimilarity)", "minSimilarity: $minSimilarity, withinLocationId: $withinLocationId)"
)

# The place-alias fields (clear-api #1309): `source` says whether the hit is
# one of CLEAR's own aliases, and `locationId` is the CLEAR location an alias
# points at.
_GAZETTEER_ALIAS_FIELDS = "    exact\n    locationId\n    source\n"


def _with_alias_fields(query: str) -> str:
    return query.replace("    exact\n", _GAZETTEER_ALIAS_FIELDS)


# Flipped off for the process when clear-api rejects `withinLocationId` (a
# clear-api without #1207), so each lookup isn't paid for twice.
_gazetteer_within_supported = True

# Flipped off for the process when clear-api rejects `locationId` / `source`
# (a clear-api without #1309). Hits then carry neither, and every hit is
# treated as a GeoNames hit, as before.
_gazetteer_alias_fields_supported = True


def _gazetteer_query(query: str, variables: dict) -> dict | None:
    """Run one gazetteer query, asking for the alias fields while clear-api
    has them. A rejection of those fields drops them for the process (logged
    once) and the query runs again without them."""
    global _gazetteer_alias_fields_supported
    # retries=1 (single attempt, no backoff): this tier is best-effort with a
    # LocationIQ fallback, so a transient clear-api error must not stall the
    # worker through ~6s of retry sleeps before the fallback runs.
    if _gazetteer_alias_fields_supported:
        try:
            data = _execute(_with_alias_fields(query), variables, retries=1)
            return data.get("resolveGazetteerLocation")
        except ClearApiError as exc:
            text = str(exc)
            if not ("Cannot query field" in text and "GazetteerHit" in text):
                raise
            _gazetteer_alias_fields_supported = False
            logger.warning(
                "clear-api has no GazetteerHit.locationId / source — deploy clear-api #1309; "
                "place aliases are not used for this process"
            )
    data = _execute(query, variables, retries=1)
    return data.get("resolveGazetteerLocation")


def resolve_gazetteer_location(
    name: str,
    *,
    country_code: str | None = None,
    min_similarity: float | None = None,
    within_location_id: str | None = None,
) -> dict | None:
    """Resolve a place name against clear-api's offline GeoNames gazetteer.

    Returns the GazetteerHit dict (latitude/longitude, featureClass, score,
    exact, …) or None when nothing matches. The hybrid geoparser's first,
    offline tier; LocationIQ is the fallback for landmarks/POIs it lacks.

    clear-api checks its own place aliases before GeoNames. An alias hit has
    ``source == "ALIAS"`` and a ``locationId``: the CLEAR location to use
    directly. Against a clear-api without those fields, they are dropped
    (logged once) and every hit is a GeoNames hit.

    `within_location_id` keeps only matches inside that location. Against a
    clear-api that doesn't know the argument yet, it's dropped (logged once)
    and the caller's own area check is what remains.
    """
    global _gazetteer_within_supported
    variables: dict = {"name": name}
    if country_code is not None:
        variables["countryCode"] = country_code
    if min_similarity is not None:
        variables["minSimilarity"] = min_similarity
    if within_location_id and _gazetteer_within_supported:
        try:
            return _gazetteer_query(
                RESOLVE_GAZETTEER_LOCATION_WITHIN,
                {**variables, "withinLocationId": within_location_id},
            )
        except ClearApiError as exc:
            if "withinLocationId" not in str(exc):
                raise
            _gazetteer_within_supported = False
            logger.warning(
                "clear-api rejects resolveGazetteerLocation(withinLocationId) — "
                "deploy clear-api #1207; querying without it for this process"
            )
    return _gazetteer_query(RESOLVE_GAZETTEER_LOCATION, variables)


GET_CRISIS_CANONICAL = """
query CrisisCanonical($id: String!) {
  crisis(id: $id) {
    id
    title
    summary
    scenarios
    needs
  }
}
"""

GET_EVENT_CANONICAL = """
query EventCanonical($id: String!) {
  event(id: $id) {
    id
    title
    description
  }
}
"""

GET_LOCATION_CANONICAL = """
query LocationCanonical($id: String!) {
  location(id: $id) {
    id
    name
  }
}
"""

GET_SITUATION_CANONICAL = """
query SituationAnalysisById($id: String!) {
  situationAnalysisById(id: $id) {
    id
    data
  }
}
"""

GET_ANALYSIS_CANONICAL = """
query AnalysisById($id: String!) {
  analysisById(id: $id) {
    id
    data
  }
}
"""

GET_GROUND_MESSAGE_CANONICAL = """
query GroundMessageForTranslation($id: String!) {
  groundMessageForTranslation(id: $id) {
    id
    text
    language
  }
}
"""


def _execute_allow_missing(query: str, variables: dict[str, Any]) -> dict[str, Any]:
    """``_execute`` for canonical fetches: a NOT_FOUND GraphQL error — the entity
    was deleted/superseded after it was enqueued — returns ``{}`` instead of
    raising, so the caller's ``result.get(key)`` yields ``None`` and the
    translation drain drops the stale queue rows (rather than re-failing the same
    poison entry every tick). Any other error still propagates.

    Needed because clear-api's `crisis` resolver *throws* NOT_FOUND where the
    `event`/`location`/… resolvers return null; this normalises both to None.
    """
    try:
        return _execute(query, variables)
    except GraphQLErrors as exc:
        if "NOT_FOUND" in exc.codes():
            logger.info("clear-api NOT_FOUND for %s — entity gone, treating as missing", variables)
            return {}
        raise


def get_crisis_canonical(crisis_id: str) -> dict | None:
    """Fetch only the four translatable fields of a crisis. Used by the
    translation step in tasks/crisis.py to feed Claude the current
    canonical English text after all in-task writes have committed.

    Relies on the pipeline user's language being 'en' so the resolver
    overlay short-circuits and returns canonical values — if that ever
    changes, swap to an explicit `Accept-Language: en` header in
    `_execute`.
    """
    result = _execute_allow_missing(GET_CRISIS_CANONICAL, {"id": crisis_id})
    return result.get("crisis")


def get_event_canonical(event_id: str) -> dict | None:
    """Fetch the two translatable fields of an event (title,
    description). Same pipeline-language invariant as
    get_crisis_canonical above."""
    result = _execute_allow_missing(GET_EVENT_CANONICAL, {"id": event_id})
    return result.get("event")


def get_location_canonical(location_id: str) -> dict | None:
    """Fetch the one translatable field of a location (name). Same
    pipeline-language invariant as get_crisis_canonical above."""
    result = _execute_allow_missing(GET_LOCATION_CANONICAL, {"id": location_id})
    return result.get("location")


def get_situation_canonical(situation_analysis_id: str) -> dict | None:
    """Fetch a situation analysis by id and project it to its translatable
    prose (summary text, risk/hazard/displacement bullets, sector prose,
    change notes). Numbers, enums, ids and sources are dropped so the
    translator only ever sees prose — see providers/situation_prose.py.

    Same pipeline-language ('en') invariant as get_crisis_canonical: the
    `data` field is overlaid per-locale by the resolver, so this returns
    canonical English only while the pipeline user's language is 'en'.
    """
    result = _execute_allow_missing(GET_SITUATION_CANONICAL, {"id": situation_analysis_id})
    row = result.get("situationAnalysisById")
    if not row:
        return None
    return extract_situation_prose(row.get("data") or {})


def get_analysis_canonical(analysis_id: str) -> dict | None:
    """Fetch a unified analysis (ADR-0007) by id and project it to its
    translatable prose. The payload shares the situation-analysis taxonomy, so
    the same prose extractor applies (including the scenarios prose). Same
    pipeline-language ('en') invariant as get_situation_canonical."""
    result = _execute_allow_missing(GET_ANALYSIS_CANONICAL, {"id": analysis_id})
    row = result.get("analysisById")
    if not row:
        return None
    return extract_situation_prose(row.get("data") or {})


def get_ground_message_canonical(message_id: str) -> dict | None:
    """Fetch a hotline message for on-demand translation: ``{text,
    language}``. ``text`` is the reporter's original words (already
    phone-redacted at ingest) — NOT English — and ``language`` is clear-api's
    intake detection (``"ar"``, ``"en"``, …), None when unknown. No sender
    identity is exposed. None when the message no longer exists."""
    result = _execute_allow_missing(GET_GROUND_MESSAGE_CANONICAL, {"id": message_id})
    row = result.get("groundMessageForTranslation")
    if not row:
        return None
    return {"text": row.get("text") or "", "language": row.get("language")}


# ─── Translations ─────────────────────────────────────────────────────────────

GET_TRANSLATIONS = """
query Translations($entityType: String!, $entityId: String!) {
  translations(entityType: $entityType, entityId: $entityId) {
    locale
    data
    sourceHashes
  }
}
"""

UPSERT_TRANSLATIONS = """
mutation UpsertTranslations($input: UpsertTranslationsInput!) {
  upsertTranslations(input: $input) {
    entityType
    entityId
    locales
  }
}
"""

GET_ENTITIES_MISSING_TRANSLATION = """
query EntitiesMissingTranslation($entityType: String!, $locale: String!) {
  entitiesMissingTranslation(entityType: $entityType, locale: $locale)
}
"""


def get_translations(entity_type: str, entity_id: str) -> list[dict]:
    """Fetch every translation row currently stored for the entity.
    Returns an empty list when nothing has been written yet (cold start).
    Admin/pipeline auth required at the API.
    """
    result = _execute(
        GET_TRANSLATIONS,
        {"entityType": entity_type, "entityId": entity_id},
    )
    return result.get("translations") or []


def get_entities_missing_translation(
    entity_type: str,
    locale: str,
) -> list[str]:
    """IDs of entities (of `entity_type`) that have no translation row
    for `locale`. Lets the backfill driver dispatch only entities the
    worker would actually translate, skipping the noisy "all current"
    path inside translate_and_upsert. Stale rows (row exists with
    out-of-date hashes) are NOT returned — they're rare and handled
    by per-entity enrichment hooks.
    """
    result = _execute(
        GET_ENTITIES_MISSING_TRANSLATION,
        {"entityType": entity_type, "locale": locale},
    )
    return result.get("entitiesMissingTranslation") or []


# ─── Ground intel (WhatsApp signal pipeline) ──────────────────────────────
# Staging-tier surface owned by clear-api (groundSources / groundThreads /
# groundMessages). Message text arrives already redacted (phone numbers
# stripped at persistence); senderRef is pseudonymous.

GROUND_MESSAGES_FOR_CLASSIFICATION = """
query GroundMessagesForClassification(
  $groundSourceId: String!
  $limit: Int
  $unclassifiedOnly: Boolean
  $awaitingTranscript: Boolean
) {
  groundMessagesForClassification(
    groundSourceId: $groundSourceId
    limit: $limit
    unclassifiedOnly: $unclassifiedOnly
    awaitingTranscript: $awaitingTranscript
  ) {
    id
    text
    sentAt
    senderRef
    hasMedia
    voiceMediaKeys
    hasVoice
    transcript
    classification
    threadId
  }
}
"""

UPSERT_GROUND_MESSAGE_CLASSIFICATIONS = """
mutation UpsertGroundMessageClassifications(
  $inputs: [GroundMessageClassificationInput!]!
) {
  upsertGroundMessageClassifications(inputs: $inputs)
}
"""


def ground_messages_for_classification(
    ground_source_id: str,
    limit: int | None = None,
    *,
    unclassified_only: bool = False,
    awaiting_transcript: bool = False,
) -> list[dict]:
    """Fetch a ground source's messages, oldest first, up to `limit`.

    With no filter this is ALL of the source's messages (classified or
    not), so the window is the oldest `limit` rows and stops moving once
    those are done. Drains must pass the filter for their own queue:
    `unclassified_only` (classification null) or `awaiting_transcript`
    (hotline voice note with no transcript). Filtering happens server-side.
    """
    variables: dict = {"groundSourceId": ground_source_id}
    if limit is not None:
        variables["limit"] = limit
    if unclassified_only:
        variables["unclassifiedOnly"] = True
    if awaiting_transcript:
        variables["awaitingTranscript"] = True
    result = _execute(GROUND_MESSAGES_FOR_CLASSIFICATION, variables)
    return result.get("groundMessagesForClassification") or []


def upsert_ground_message_classifications(inputs: list[dict]) -> int:
    """Write classifications back to clear-api. Each input row must shape as
    {messageId, classification, uncertaintyMarker} — uncertaintyMarker may
    be None when the contributor attached no uncertainty tag. The server
    returns a scalar count of upserted rows."""
    if not inputs:
        return 0
    result = _execute(UPSERT_GROUND_MESSAGE_CLASSIFICATIONS, {"inputs": inputs})
    return result.get("upsertGroundMessageClassifications") or 0


GROUND_THREADS_FOR_SOURCE = """
query GroundThreadsForSource($groundSourceId: String!, $states: [String!]) {
  groundThreadsForSource(groundSourceId: $groundSourceId, states: $states) {
    id
    title
    lifecycleState
    reviewState
    messageIds
  }
}
"""


def ground_threads_for_source(
    ground_source_id: str,
    states: list[str] | None = None,
) -> list[dict]:
    """Fetch a source's existing incident threads.

    Used before the threading stage so a later run can APPEND to a thread
    created by an earlier run (a correction or retraction that arrives
    after its incident was threaded) instead of minting an orphan thread.
    `states` optionally filters by lifecycle state.
    """
    variables: dict = {"groundSourceId": ground_source_id}
    if states is not None:
        variables["states"] = states
    result = _execute(GROUND_THREADS_FOR_SOURCE, variables)
    return result.get("groundThreadsForSource") or []


GROUND_THREAD_DRAFTS_FOR_SOURCE = """
query GroundThreadDraftsForSource($groundSourceId: String!) {
  groundThreadsForSource(groundSourceId: $groundSourceId) {
    id
    reviewState
    draftTitle
  }
}
"""


def ground_thread_drafts_for_source(ground_source_id: str) -> list[dict]:
    """A source's threads with just enough to tell whether each has an
    enrichment draft yet (`draftTitle` null = none). Used by the one-off
    draft backfill (defs/ground/backfill.py)."""
    result = _execute(GROUND_THREAD_DRAFTS_FOR_SOURCE, {"groundSourceId": ground_source_id})
    return result.get("groundThreadsForSource") or []


UPSERT_GROUND_THREADS = """
mutation UpsertGroundThreads($inputs: [GroundThreadUpsertInput!]!) {
  upsertGroundThreads(inputs: $inputs)
}
"""


def upsert_ground_threads(inputs: list[dict]) -> list[str | None]:
    """Create/update incident threads and attach their messages. Each input
    row shapes as {groundSourceId, title, lifecycleState, messageIds} plus
    an optional threadId — when threadId is set, the server APPENDS the
    messageIds to that existing (non-promoted) thread and updates its
    lifecycleState/title instead of creating a new thread. Returns thread
    ids index-aligned with `inputs` (entries may be null for rejected rows).
    """
    if not inputs:
        return []
    result = _execute(UPSERT_GROUND_THREADS, {"inputs": inputs})
    return result.get("upsertGroundThreads") or []


PIPELINE_GROUND_SOURCE_IDS = """
query PipelineGroundSourceIds($kind: String, $isActive: Boolean) {
  pipelineGroundSourceIds(kind: $kind, isActive: $isActive)
}
"""


def pipeline_ground_source_ids(
    kind: str | None = None,
    is_active: bool | None = True,
) -> list[str]:
    """Enumerate ground source ids for the hotline enrichment drain to
    poll — a minimal projection (ids only, no consent/policy fields) next
    to the admin/analyst-facing `groundSources` query."""
    variables: dict = {}
    if kind is not None:
        variables["kind"] = kind
    if is_active is not None:
        variables["isActive"] = is_active
    result = _execute(PIPELINE_GROUND_SOURCE_IDS, variables)
    return result.get("pipelineGroundSourceIds") or []


UPSERT_GROUND_THREAD_DRAFTS = """
mutation UpsertGroundThreadDrafts($inputs: [GroundThreadDraftInput!]!) {
  upsertGroundThreadDrafts(inputs: $inputs)
}
"""


def upsert_ground_thread_drafts(inputs: list[dict]) -> int:
    """Write enrichment drafts back to clear-api. Each input row shapes as
    {threadId, draftTitle, draftSeverity, draftLocationId,
    draftDisasterType} — omit/None fields leave the existing draft value
    unchanged. Returns the number of threads updated."""
    if not inputs:
        return 0
    result = _execute(UPSERT_GROUND_THREAD_DRAFTS, {"inputs": inputs})
    return result.get("upsertGroundThreadDrafts") or 0


UPSERT_GROUND_MESSAGE_TRANSCRIPTS = """
mutation UpsertGroundMessageTranscripts($inputs: [GroundMessageTranscriptInput!]!) {
  upsertGroundMessageTranscripts(inputs: $inputs)
}
"""


def upsert_ground_message_transcripts(inputs: list[dict]) -> int:
    """Write voice-note transcriptions back to clear-api. Each input row
    shapes as {messageId, transcript}. Returns the number of messages
    updated."""
    if not inputs:
        return 0
    result = _execute(UPSERT_GROUND_MESSAGE_TRANSCRIPTS, {"inputs": inputs})
    return result.get("upsertGroundMessageTranscripts") or 0


MARK_GROUND_MESSAGES_FAILED = """
mutation MarkGroundMessagesFailed($inputs: [GroundMessageFailureInput!]!) {
  markGroundMessagesFailed(inputs: $inputs)
}
"""


def mark_ground_messages_failed(inputs: list[dict]) -> int:
    """Durably mark messages a ground drain has given up on. Each input row
    shapes as {messageId, stage, error} — stage is "ENRICH" or
    "TRANSCRIBE". A marked message drops out of that stage's queue in
    `ground_messages_for_classification` until a reviewer retries it; the
    server stores `error` truncated and phone-redacted, and leaves a
    message whose stage already succeeded unmarked. Returns the number of
    messages marked."""
    if not inputs:
        return 0
    result = _execute(MARK_GROUND_MESSAGES_FAILED, {"inputs": inputs})
    return result.get("markGroundMessagesFailed") or 0


def upsert_translations(
    entity_type: str,
    entity_id: str,
    translations: list[dict],
) -> dict:
    """Write/replace per-locale translation rows. Each entry in
    `translations` must shape as:
        {"locale": "ar", "data": {...}, "sourceHashes": {field: "sha256:..."}}

    Mirrors clear-api's UpsertTranslationsInput exactly. The mutation
    runs the per-locale upserts in a single DB transaction so a partial
    failure can't leave the entity with some locales written and others
    missing.
    """
    result = _execute(
        UPSERT_TRANSLATIONS,
        {
            "input": {
                "entityType": entity_type,
                "entityId": entity_id,
                "translations": translations,
            }
        },
    )
    return result["upsertTranslations"]


# ─── Translation queue (the durable stage between entity creation & translate) ─

PENDING_TRANSLATIONS = """
query PendingTranslations($first: Int, $entityType: String, $locale: String) {
  pendingTranslations(first: $first, entityType: $entityType, locale: $locale) {
    entityType
    entityId
    locale
  }
}
"""

ENQUEUE_TRANSLATION = """
mutation EnqueueTranslation($entityType: String!, $entityId: String!, $locale: String!) {
  enqueueTranslation(entityType: $entityType, entityId: $entityId, locale: $locale) {
    entityType
    entityId
    locale
  }
}
"""

MARK_TRANSLATED = """
mutation MarkTranslated($entityType: String!, $entityId: String!, $locale: String!) {
  markTranslated(entityType: $entityType, entityId: $entityId, locale: $locale)
}
"""


def pending_translations(
    first: int = 200, entity_type: str | None = None, locale: str | None = None
) -> list[dict]:
    """Drain the translation queue oldest-first (optionally filtered by
    entityType/locale). Each row is {entityType, entityId, locale}."""
    result = _execute(
        PENDING_TRANSLATIONS,
        {"first": first, "entityType": entity_type, "locale": locale},
    )
    return result.get("pendingTranslations") or []


def enqueue_translation(entity_type: str, entity_id: str, locale: str) -> dict:
    """Enqueue an entity for (re)translation at a locale (idempotent per
    entityType/entityId/locale)."""
    return _execute(
        ENQUEUE_TRANSLATION,
        {"entityType": entity_type, "entityId": entity_id, "locale": locale},
    )["enqueueTranslation"]


def mark_translated(entity_type: str, entity_id: str, locale: str) -> bool:
    """Remove an entity/locale from the queue. ``upsert_translations`` already
    clears the row on write, so this is only needed for explicit drops."""
    return _execute(
        MARK_TRANSLATED,
        {"entityType": entity_type, "entityId": entity_id, "locale": locale},
    )["markTranslated"]


# ─── Events pending alert (the durable stage between grouping & alert) ─────────

EVENTS_PENDING_ALERT = """
query EventsPendingAlert($first: Int, $minSeverity: Int, $maxAgeHours: Int) {
  eventsPendingAlert(first: $first, minSeverity: $minSeverity, maxAgeHours: $maxAgeHours) {
    id
    title
    description
    types
    severity
    casualties
    populationAffected
    validFrom
    validTo
    lastSignalCreatedAt
    originLocation { id name level ancestorIds }
    destinationLocation { id name level ancestorIds }
    generalLocation { id name level ancestorIds }
  }
}
"""


def events_pending_alert(
    first: int = 100, min_severity: int = 4, max_age_hours: int = 48
) -> list[dict]:
    """Events with severity >= ``min_severity``, no alert yet, and a signal within
    the last ``max_age_hours`` (real-world time) — the alert stage's queue. The age
    bound keeps historical backlog / backdated backfill out of alerting; 0 disables it."""
    result = _execute(
        EVENTS_PENDING_ALERT,
        {"first": first, "minSeverity": min_severity, "maxAgeHours": max_age_hours},
    )
    return result.get("eventsPendingAlert") or []


# ═══════════════════════════════════════════════════════════════════════════
# Tasks and Workers (clear-api ADR-0010)
#
# The generic Task queue: a Worker claims Tasks of a kind under a lease,
# heartbeats, and completes or fails them. Every call here authenticates as
# the `worker` service user (CLEAR_WORKER_API_KEY), never the pipeline user:
# `worker` is the only role allowed to claim, and it can write nothing but
# the Tasks it holds. The per-claim `leaseToken` the
# claim returns must accompany every later write.
# ═══════════════════════════════════════════════════════════════════════════

TASK_FIELDS = """
    id
    kind
    subjectType
    subjectId
    payload
    status
    leaseToken
    leaseExpiresAt
    attempts
    maxAttempts
    cancelRequestedAt
    outcome
    lastError
    completedAt
"""

CLAIM_TASKS = f"""
mutation ClearPipelineClaimTasks($kind: String!, $limit: Int) {{
  claimTasks(kind: $kind, limit: $limit) {{ {TASK_FIELDS} }}
}}
"""

HEARTBEAT_TASK = f"""
mutation ClearPipelineHeartbeatTask($id: String!, $leaseToken: String!) {{
  heartbeatTask(id: $id, leaseToken: $leaseToken) {{ {TASK_FIELDS} }}
}}
"""

COMPLETE_TASK = f"""
mutation ClearPipelineCompleteTask(
  $id: String!, $leaseToken: String!, $result: JSON!, $usage: TaskUsageInput
) {{
  completeTask(id: $id, leaseToken: $leaseToken, result: $result, usage: $usage) {{
    {TASK_FIELDS}
  }}
}}
"""

FAIL_TASK = f"""
mutation ClearPipelineFailTask($id: String!, $leaseToken: String!, $error: String!) {{
  failTask(id: $id, leaseToken: $leaseToken, error: $error) {{ {TASK_FIELDS} }}
}}
"""

# The lease outcomes a Worker branches on (clear-api `extensions.subCode`).
_LEASE_SUB_CODES = ("NOT_LEASE_OWNER", "NOT_LEASED")


class TaskLeaseError(RuntimeError):
    """The Task is no longer this Worker's to write: the lease lapsed and was
    reclaimed (NOT_LEASE_OWNER) or the Task is no longer LEASED at all
    (NOT_LEASED — completed, failed or cancelled elsewhere). Stop working on
    it; never retry the write."""


def _worker_key() -> str:
    return _require_env("CLEAR_WORKER_API_KEY")


def _task_write(query: str, variables: dict[str, Any], field: str) -> dict[str, Any]:
    """A Worker write: one attempt (a lease write is not idempotent across a
    reclaim). clear-api's answer is read from the error's ``extensions``: a
    lease subCode is a TaskLeaseError (the Task is no longer ours), a
    BAD_USER_INPUT is a ClearApiError (the write itself is wrong and must not
    be retried)."""
    try:
        data = _execute(query, variables, retries=1, api_key=_worker_key())
    except GraphQLErrors as exc:
        if exc.sub_codes() & set(_LEASE_SUB_CODES):
            raise TaskLeaseError(str(exc)) from exc
        if "BAD_USER_INPUT" in exc.codes():
            raise ClearApiError(exc.messages() or str(exc)) from exc
        raise
    return data[field]


def claim_tasks(kind: str, *, limit: int = 1) -> list[dict[str, Any]]:
    """Lease up to ``limit`` of the oldest claimable Tasks of ``kind``. Each
    returned Task carries the ``leaseToken`` every later write needs."""
    data = _execute(CLAIM_TASKS, {"kind": kind, "limit": limit}, api_key=_worker_key())
    return data.get("claimTasks") or []


def heartbeat_task(task_id: str, lease_token: str) -> dict[str, Any]:
    """Extend the lease. Read ``status`` on the result: CANCELLED means stop."""
    return _task_write(HEARTBEAT_TASK, {"id": task_id, "leaseToken": lease_token}, "heartbeatTask")


def complete_task(
    task_id: str,
    lease_token: str,
    *,
    result: dict[str, Any],
    usage: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Report the Task done with the handler's ``result`` (and ``usage`` if it
    ran a model). clear-api answers BAD_USER_INPUT (a ClearApiError here) if
    it rejects the write."""
    variables: dict[str, Any] = {"id": task_id, "leaseToken": lease_token, "result": result}
    if usage is not None:
        variables["usage"] = usage
    return _task_write(COMPLETE_TASK, variables, "completeTask")


def fail_task(task_id: str, lease_token: str, error: str) -> dict[str, Any]:
    """Give the Task up with an error: PENDING again while attempts remain,
    FAILED with this error once they are used up."""
    return _task_write(FAIL_TASK, {"id": task_id, "leaseToken": lease_token, "error": error[:2000]}, "failTask")
