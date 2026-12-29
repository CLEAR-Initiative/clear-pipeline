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

import hashlib
import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from logging import Logger

# Keys the enriched chunk carries for the KB row builder; a chunk WITHOUT
# ``_ENRICHED`` is a light (signal) chunk and keeps the title+lead treatment.
_ENRICHED = "enriched"

# S3 prefix for the enriched-chunk reuse cache (the gx context path's equivalent
# of the weekly ``enrich.py`` ``s3_enriched_key``).
_GX_ENRICHED_PREFIX = "kb/gx/enriched"


class TransientLocationError(Exception):
    """A location lookup hit a transient (5xx/transport) failure, as opposed to a
    genuine miss. Raised by the context path's resolver so ``enrich_chunks`` can
    refuse to cache a report whose location would otherwise be silently dropped
    and locked in on reuse."""


def _cache_id(report_id: str, chunks: list[dict]) -> str:
    """A cache id unique to THIS set of chunks, not just the report. ``enrich_chunks``
    runs once per document SEGMENT, and a report's segments share one ``report_id``
    — so keying on ``report_id`` alone lets two segments with the same chunk count
    overwrite/return each other's rows. Fold a fingerprint of the chunk texts into
    the id so each distinct chunk set caches independently (and a re-extraction that
    changes the text misses the stale entry rather than reusing it)."""
    h = hashlib.sha256()
    for c in chunks:
        h.update((c.get("text") or "").encode("utf-8"))
        h.update(b"\x00")
    return f"{report_id}:{h.hexdigest()[:16]}"


def _enriched_cache_key(cache_id: str) -> str:
    safe = cache_id.replace("/", "_").replace(":", "_")
    return f"{_GX_ENRICHED_PREFIX}/{safe}.jsonl"


@dataclass(frozen=True)
class EnrichDeps:
    """Injected I/O for per-chunk enrichment, built once per batch."""

    # (doc_text, chunk_text, cache_key) -> context prefix; None skips the prefix
    # (the KB_SKIP_CONTEXTUALIZATION kill switch) but extraction still runs.
    run_context: Callable[[str, str, str], str] | None
    run_extraction: Callable[[str], object]   # (embedded_text) -> ExtractedParameters
    resolve_location: Callable[[object], str | None]
    # Optional enriched-chunk reuse cache (S3 in prod, None in tests). Lets a resume
    # after a mid-run failure skip the per-chunk LLM calls for chunk sets a prior run
    # already enriched — the expensive part of the context branch. Keyed by a cache
    # id (report_id + chunk fingerprint). ``write_enriched`` is None when
    # contextualization is skipped, so a degraded run never gets cached.
    read_enriched: Callable[[str], "list[dict] | None"] | None = None    # (cache_id) -> cached chunks or None
    write_enriched: Callable[[str, list[dict]], None] | None = None       # (cache_id, enriched_chunks) -> persist


def build_enrich_deps(log: "Logger", budget=None) -> EnrichDeps:
    """Wire the real enrich seams: the ``context`` + ``extraction`` LLM providers
    (the former dropped under the kill switch) and the location resolver. Heavy
    imports stay inside."""
    from clear_pipeline.defs.knowledgebase.enrich import (
        LocationRef,
        _run_context,
        _run_extraction,
    )
    from clear_pipeline.llm_telemetry import charging
    from clear_pipeline.providers import clear_api, make_llm_provider
    from clear_pipeline.providers.guardrails import load_guardrails
    from clear_pipeline.providers.s3 import s3_client
    from clear_pipeline.signals.config import settings

    skip = load_guardrails().skip_contextualization
    llm_context = None if skip else make_llm_provider("context")
    llm_extract = make_llm_provider("extraction")

    def run_context(doc_text: str, chunk_text: str, cache_key: str) -> str:
        with charging(budget, llm_context, role="context"):
            return _run_context(llm_context, doc_text, chunk_text, cache_key=cache_key)

    def run_extraction(embedded_text: str):
        with charging(budget, llm_extract, role="extraction"):
            return _run_extraction(llm_extract, embedded_text)

    def resolve_location(ref: LocationRef) -> str | None:
        """Like the weekly ``_resolve_location`` but SIGNALS a transient failure
        instead of swallowing it: a genuine miss returns None (cacheable), a 4xx
        propagates as ``ClearApiError``, and a 5xx/transport hiccup raises
        ``TransientLocationError`` so the caller refuses to cache a dropped location."""
        try:
            return clear_api.resolve_location(pcode=ref.pcode, name=ref.name, admin_level=ref.admin_level)
        except clear_api.ClearApiError:
            raise
        except Exception as exc:  # noqa: BLE001 — 5xx/transport: retryable, not a genuine miss
            raise TransientLocationError(str(exc)) from exc

    s3 = s3_client()
    bucket = settings.s3_bucket

    def read_enriched(cache_id: str) -> "list[dict] | None":
        """Cached enriched chunks for this chunk set, or None to (re-)enrich. Reuses
        only a COMPLETE prior enrichment (every row carries its enriched block). The
        read AND parse are both guarded, so a missing, unreadable, or malformed
        cache file is a miss that rebuilds rather than an error that drops the report."""
        try:
            body = s3.get_object(Bucket=bucket, Key=_enriched_cache_key(cache_id))["Body"].read()
            rows = [json.loads(line) for line in body.decode("utf-8").splitlines() if line.strip()]
        except Exception:  # noqa: BLE001 — missing / unreadable / malformed → re-enrich
            return None
        if not rows or not all(_ENRICHED in r for r in rows):
            return None
        return rows

    def write_enriched(cache_id: str, enriched: list[dict]) -> None:
        body = "\n".join(json.dumps(c) for c in enriched).encode("utf-8")
        try:
            s3.put_object(Bucket=bucket, Key=_enriched_cache_key(cache_id), Body=body)
        except Exception as exc:  # noqa: BLE001 — cache is best-effort; never fail the report
            log.warning("[enrich] cache write failed for %s: %s", cache_id, exc)

    return EnrichDeps(
        run_context=run_context if llm_context is not None else None,
        run_extraction=run_extraction,
        resolve_location=resolve_location,
        read_enriched=read_enriched,
        # Only cache when contextualization actually ran — a KB_SKIP_CONTEXTUALIZATION
        # run produces context-less chunks that must not be reused once the switch is off.
        write_enriched=write_enriched if llm_context is not None else None,
    )


def enrich_chunks(
    doc_text: str, chunks: list[dict], *, report_id: str, deps: EnrichDeps, log: "Logger", budget=None,
) -> list[dict]:
    """Return ``chunks`` each augmented with ``context_prefix`` / ``embedded_text``
    and an ``enriched`` block (resolved locations + unresolved pcodes + time range +
    event types + need sectors). Mirrors ``kb_enriched_chunks``'s per-chunk work,
    reusing its functions. Per-chunk best-effort: a chunk whose enrichment fails
    falls back to its light form (unenriched) rather than dropping the report.

    Reuse: if a prior run cached a COMPLETE enrichment for this exact chunk set
    (``deps.read_enriched``), return it and skip all the per-chunk LLM calls. A
    freshly-enriched chunk set is cached (``deps.write_enriched``) only when every
    chunk enriched cleanly AND no location lookup hit a transient failure, so a
    degraded run is never cached and locked in."""
    cache_id = _cache_id(report_id, chunks)
    if deps.read_enriched is not None:
        cached = deps.read_enriched(cache_id)
        if cached is not None:
            log.info("[enrich] report %s: reusing %d cached enriched chunks", report_id, len(cached))
            return cached
    if budget is not None and not budget.allow_more_spend():
        log.warning(
            "[enrich] run budget reached ($%.4f of $%.2f) — report %s embeds its light chunks "
            "(no new model calls); re-run to enrich",
            budget.spent, budget.cap, report_id,
        )
        return chunks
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
                try:
                    loc_id = deps.resolve_location(ref)
                except TransientLocationError as exc:
                    # Keep the chunk's context + params, but a transient miss must not
                    # be cached — next run retries the lookup instead of reusing a
                    # silently-dropped location.
                    had_failure = True
                    log.warning("[enrich] report %s: transient location lookup failure: %s", report_id, exc)
                    continue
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
        deps.write_enriched(cache_id, out)
    return out
