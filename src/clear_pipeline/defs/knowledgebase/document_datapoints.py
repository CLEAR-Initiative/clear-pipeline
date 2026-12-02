"""Datapoint extraction for router-routed **document** reports (C-1661).

The weekly ``kb_datapoints`` asset ran the 6-domain structured extraction once per
report; this drives the SAME reusable function —
:func:`clear_pipeline.defs.knowledgebase.datapoints_extract.extract_datapoints_for_one_report`
— from the context branch, over the report's **carried** ``doc_text``. So an
analysis-labelled document report gets exactly the weekly datapoint treatment
without re-reading the PDF: the context branch is "the back half of
``kb_downstream_job``" (plan §4), reusing the function layer rather than the
country-partitioned assets (which re-parse).

**Aggregation is NOT here.** The four-tier rollup is an inherently periodic,
country-level operation (window + first-run detection) that reads the
``report_datapoints`` rows this writes. This module only does the per-report
*extraction*; the context path re-triggers the rollup once per batch country via
the shared :func:`~clear_pipeline.defs.knowledgebase.datapoints_aggregate.refresh_country_datapoint_aggregation`
(the same code the weekly ``kb_datapoint_aggregations`` asset runs) — which is why
this returns the extraction summary (it carries ``reporting_period_end``, needed
for that rollup's retrospective window).

All I/O is injected (:class:`DatapointDeps`) so the orchestration — the kill
switch, idempotency, per-report failure isolation — is unit-tested without an LLM
or clear-api; :func:`build_datapoint_deps` wires the real seams.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from logging import Logger

    from clear_pipeline.providers.intake_record import IntakeRecord


def datapoints_enabled() -> bool:
    """Datapoints run for every document report in context (core input
    processing, per the design) unless the shared KB kill-switch
    (``KB_SKIP_CONTEXTUALIZATION``) is set — the same switch the weekly
    ``kb_datapoints`` asset honors."""
    from clear_pipeline.providers.guardrails import load_guardrails

    return not load_guardrails().skip_contextualization


@dataclass(frozen=True)
class DatapointDeps:
    """Injected I/O for the per-report extraction. Built once per ingest (the LLM
    provider is reused across the batch)."""

    extract: Callable          # extract_datapoints_for_one_report
    already_extracted: Callable[[str], bool]   # report_datapoints_exist(report_id, version)
    llm: object                # the "datapoints" LLM provider


def build_datapoint_deps(log: "Logger") -> DatapointDeps:
    """Wire the real extraction: the ``datapoints`` LLM provider, the reused
    per-report extractor, and clear-api's idempotency check. Heavy imports stay
    inside so importing the context module never pulls the datapoint stack."""
    from clear_pipeline.defs.knowledgebase.datapoints_extract import (
        extract_datapoints_for_one_report,
    )
    from clear_pipeline.defs.knowledgebase.datapoints_schemas import SCHEMA_VERSION
    from clear_pipeline.providers import clear_api, make_llm_provider

    def already_extracted(report_id: str) -> bool:
        try:
            return clear_api.report_datapoints_exist(report_id, schema_version=SCHEMA_VERSION)
        except Exception:  # noqa: BLE001 — a failed check re-extracts (idempotent upsert), never skips
            return False

    return DatapointDeps(
        extract=extract_datapoints_for_one_report,
        already_extracted=already_extracted,
        llm=make_llm_provider("datapoints"),
    )


def extract_report_datapoints(
    rec: "IntakeRecord", *, report_id: str, deps: DatapointDeps, log: "Logger",
) -> "dict | None":
    """Extract datapoints for ONE document report (reusing the weekly function)
    over its carried ``doc_text``; return the per-report extraction summary when a
    row was freshly written, a lightweight ``{"reused": True}`` marker when the
    report was already extracted at this schema version, or ``None`` when there was
    nothing to extract.

    The fresh summary is the weekly extractor's own dict — it carries
    ``reporting_period_end``, which the context path's aggregation back-half needs
    for retrospective window widening (the ``IntakeRecord`` does NOT carry it). The
    ``reused`` marker carries no period but is deliberately non-``None`` so the
    context path still groups the country and re-triggers its aggregation (see the
    ``already_extracted`` branch below). Only a genuine nothing — no ``doc_text``,
    an extraction failure, or all domains empty — returns ``None``.

    ``report_id`` is the report-level KB key (the bare native id — same key the
    weekly ``report_datapoints`` rows use, so extraction is idempotent and the two
    paths' rows coincide). No ``doc_text`` (a routed signal, not a document) →
    nothing to extract. Idempotent (a report already extracted at this schema
    version returns the ``reused`` marker, not a re-extraction). Best-effort: any
    failure logs and returns ``None`` rather than breaking the KB/context write
    (``_NothingExtracted`` — all domains failed — included)."""
    if not rec.doc_text:
        return None
    if deps.already_extracted(report_id):
        # Already extracted at this schema version: don't re-run the LLM, but DON'T
        # drop the report either. Return a marker so the context path still keys this
        # country into the post-loop aggregation refresh — a prior run may have
        # written the datapoints but failed (or never reached) the refresh, and the
        # rollup recomputes from the STORED rows, so a rerun must re-trigger it.
        # A bare ``None`` here left totals permanently stale once the weekly
        # kb_fetch_sensor trigger is retired (C-1661 P1). The marker carries no
        # ``reporting_period_end`` — reused reports don't widen the retrospective
        # window; per-country first-run detection still backfills a country whose
        # aggregation never completed.
        return {"reused": True}
    try:
        return deps.extract(
            report_id=report_id,
            report_title=rec.title or f"{rec.source} {report_id}",
            source_url=rec.url or "",
            published_at=rec.published_at,
            doc_text=rec.doc_text,
            llm=deps.llm,
            country_iso3=rec.country_iso3,
            storage_iso3=rec.country_iso3 or "sdn",
            publisher_name=rec.publisher_name,
            publisher_homepage=rec.publisher_homepage,
            log_context=log,
        )
    except Exception as exc:  # noqa: BLE001 — datapoints never break the KB/context write
        log.warning("[datapoints] extraction failed for %s: %s", report_id, exc)
        return None
