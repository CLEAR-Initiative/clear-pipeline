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

from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from logging import Logger

# Keys the enriched chunk carries for the KB row builder; a chunk WITHOUT
# ``_ENRICHED`` is a light (signal) chunk and keeps the title+lead treatment.
_ENRICHED = "enriched"


@dataclass(frozen=True)
class EnrichDeps:
    """Injected I/O for per-chunk enrichment, built once per batch."""

    # (doc_text, chunk_text, cache_key) -> context prefix; None skips the prefix
    # (the KB_SKIP_CONTEXTUALIZATION kill switch) but extraction still runs.
    run_context: Callable[[str, str, str], str] | None
    run_extraction: Callable[[str], object]   # (embedded_text) -> ExtractedParameters
    resolve_location: Callable[[object], str | None]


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

    return EnrichDeps(
        run_context=run_context if llm_context is not None else None,
        run_extraction=run_extraction,
        resolve_location=_resolve_location,
    )


def enrich_chunks(
    doc_text: str, chunks: list[dict], *, report_id: str, deps: EnrichDeps, log: "Logger",
) -> list[dict]:
    """Return ``chunks`` each augmented with ``context_prefix`` / ``embedded_text``
    and an ``enriched`` block (resolved locations + unresolved pcodes + time range +
    event types + need sectors). Mirrors ``kb_enriched_chunks``'s per-chunk work,
    reusing its functions. Per-chunk best-effort: a chunk whose enrichment fails
    falls back to its light form (unenriched) rather than dropping the report."""
    out: list[dict] = []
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
    return out
