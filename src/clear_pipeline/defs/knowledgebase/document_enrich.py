"""Chunk enrichment for router-routed **document** reports (C-1661).

Reuses the weekly enrich functions (``_run_context`` / ``_run_extraction`` /
``_resolve_location``) to give each chunk of a document report the SAME treatment
``kb_enriched_chunks`` gave it: a doc-level **context prefix** (so the embedded
text carries report context for retrieval) and **extracted parameters** (locations
/ time range / event types / need sectors). The context branch then embeds the
contextualized ``embedded_text`` and tags the chunk with those params — over the
chunks the absorber already produced, with no re-parse.

A routed **signal** (sudan_witness — no ``doc_text``) keeps the light title+lead
path: there is no document to contextualize or extract from.

Injected (:class:`EnrichDeps`) so the per-chunk orchestration — the
contextualization kill switch, per-chunk failure isolation — is unit-tested
without an LLM; :func:`build_enrich_deps` wires the real seams.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from logging import Logger

# Keys the enriched chunk carries for the KB row builder; a chunk WITHOUT
# ``_ENRICHED`` is a light (signal) chunk and keeps the title+lead treatment.
_ENRICHED = "enriched"

# S3 prefix for the per-report enriched-chunk cache (the gx context path's
# equivalent of the weekly ``enrich.py`` ``s3_enriched_key``). Keyed by
# ``report_id`` (the context path is NOT country-partitioned, so no iso3).
_GX_ENRICHED_PREFIX = "kb/gx/enriched"


def _enriched_cache_key(report_id: str) -> str:
    safe = report_id.replace("/", "_").replace(":", "_")
    return f"{_GX_ENRICHED_PREFIX}/{safe}.jsonl"


@dataclass(frozen=True)
class EnrichDeps:
    """Injected I/O for per-chunk enrichment, built once per batch."""

    # (doc_text, chunk_text, cache_key) -> context prefix; None skips the prefix
    # (the KB_SKIP_CONTEXTUALIZATION kill switch) but extraction still runs.
    run_context: Callable[[str, str, str], str] | None
    run_extraction: Callable[[str], object]   # (embedded_text) -> ExtractedParameters
    resolve_location: Callable[[object], str | None]
    # Optional per-report enriched-chunk cache (S3 in prod, None in tests). Lets a
    # resume after a mid-run failure skip the per-chunk LLM calls for reports a
    # prior run already enriched — the expensive part of the context branch.
    read_enriched: Callable[[str, int], "list[dict] | None"] | None = None   # (report_id, n_chunks) -> cached chunks or None
    write_enriched: Callable[[str, list[dict]], None] | None = None          # (report_id, enriched_chunks) -> persist


def build_enrich_deps(log: "Logger") -> EnrichDeps:
    """Wire the real enrich seams: the ``context`` + ``extraction`` LLM providers
    (the former dropped under the kill switch) and the location resolver. Heavy
    imports stay inside."""
    from clear_pipeline.defs.knowledgebase.enrich import (
        _resolve_location,
        _run_context,
        _run_extraction,
    )
    from clear_pipeline.providers import make_llm_provider
    from clear_pipeline.providers.guardrails import load_guardrails

    skip = load_guardrails().skip_contextualization
    llm_context = None if skip else make_llm_provider("context")
    llm_extract = make_llm_provider("extraction")

    def run_context(doc_text: str, chunk_text: str, cache_key: str) -> str:
        return _run_context(llm_context, doc_text, chunk_text, cache_key=cache_key)

    def run_extraction(embedded_text: str):
        return _run_extraction(llm_extract, embedded_text)

    from clear_pipeline.providers.s3 import s3_client
    from clear_pipeline.signals.config import settings

    s3 = s3_client()
    bucket = settings.s3_bucket

    def read_enriched(report_id: str, n_chunks: int) -> "list[dict] | None":
        """Cached enriched chunks for a report, or None to (re-)enrich. Reuses only
        a COMPLETE prior enrichment: the line count must match this run's chunk
        count and every row must carry its enriched block (a run that fell back to
        light chunks under an LLM outage is never written, so is never reused)."""
        try:
            body = s3.get_object(Bucket=bucket, Key=_enriched_cache_key(report_id))["Body"].read()
        except Exception:  # noqa: BLE001 — not cached / unreadable → re-enrich
            return None
        rows = [json.loads(line) for line in body.decode("utf-8").splitlines() if line.strip()]
        if len(rows) != n_chunks or not all(_ENRICHED in r for r in rows):
            return None
        return rows

    def write_enriched(report_id: str, enriched: list[dict]) -> None:
        body = "\n".join(json.dumps(c) for c in enriched).encode("utf-8")
        try:
            s3.put_object(Bucket=bucket, Key=_enriched_cache_key(report_id), Body=body)
        except Exception as exc:  # noqa: BLE001 — cache is best-effort; never fail the report
            log.warning("[enrich] cache write failed for %s: %s", report_id, exc)

    return EnrichDeps(
        run_context=run_context if llm_context is not None else None,
        run_extraction=run_extraction,
        resolve_location=_resolve_location,
        read_enriched=read_enriched,
        write_enriched=write_enriched,
    )


def enrich_chunks(
    doc_text: str, chunks: list[dict], *, report_id: str, deps: EnrichDeps, log: "Logger",
) -> list[dict]:
    """Return ``chunks`` each augmented with ``context_prefix`` / ``embedded_text``
    and an ``enriched`` block (resolved locations + unresolved pcodes + time range +
    event types + need sectors). Mirrors ``kb_enriched_chunks``'s per-chunk work,
    reusing its functions. Per-chunk best-effort: a chunk whose enrichment fails
    falls back to its light form (unenriched) rather than dropping the report.

    Reuse: if a prior run cached a COMPLETE enrichment for this report
    (``deps.read_enriched``), return it and skip all the per-chunk LLM calls. A
    freshly-enriched report is cached (``deps.write_enriched``) only when every
    chunk enriched cleanly, so a degraded (LLM-down) run is never cached."""
    if deps.read_enriched is not None:
        cached = deps.read_enriched(report_id, len(chunks))
        if cached is not None:
            log.info("[enrich] report %s: reusing %d cached enriched chunks", report_id, len(cached))
            return cached
    out: list[dict] = []
    had_failure = False
    for chunk in chunks:
        try:
            ctx_prefix = deps.run_context(doc_text, chunk["text"], report_id) if deps.run_context else ""
            embedded_text = f"{ctx_prefix}\n\n{chunk['text']}" if ctx_prefix else chunk["text"]
            params = deps.run_extraction(embedded_text)
            resolved_ids: list[str] = []
            unresolved_pcodes: list[str] = []
            for ref in params.locations:
                loc_id = deps.resolve_location(ref)
                if loc_id:
                    resolved_ids.append(loc_id)
                elif ref.pcode:
                    unresolved_pcodes.append(ref.pcode)
            out.append({
                **chunk,
                "context_prefix": ctx_prefix,
                "embedded_text": embedded_text,
                _ENRICHED: {
                    "location_ids": resolved_ids,
                    "location_pcodes": unresolved_pcodes,
                    "time_range_start": params.time_range_start,
                    "time_range_end": params.time_range_end,
                    "event_types": list(params.event_types),
                    "need_sectors": list(params.need_sectors),
                },
            })
        except Exception as exc:  # noqa: BLE001 — isolate per-chunk; fall back to light
            log.warning("[enrich] failed for report %s chunk %s: %s",
                        report_id, chunk.get("chunk_index"), exc)
            out.append(chunk)
            had_failure = True
    if deps.write_enriched is not None and not had_failure:
        deps.write_enriched(report_id, out)
    return out
