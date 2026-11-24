"""Context-branch ingest for router-routed intake records (C-1445 slice 4).

The ingestion router (``gx_pipeline`` ``_route``) labels each
:class:`~clear_pipeline.providers.intake_record.IntakeRecord`
``occurrence`` / ``analysis`` / ``both``. Analysis- and ``both``-labelled
records have a home in the **context** pipeline — the knowledgebase.

Unlike the weekly ReliefWeb path and manual uploads, these items are **not
PDFs** and must **not** be re-parsed or re-extracted: the record already
carries its normalized text (title + lead) and its extraction (resolved
locations, event span). This module maps that record straight into a
knowledgebase chunk and embeds it, reusing the same
``upsert_knowledgebase_chunks`` write every other KB path ends in — so a
``both`` item reaches context and events off the *one* record, with no
second parse (C-1445 design §3, §5.2; AC "no re-parse / re-extract").

**Scope (slice 4):** short routed *signals* (e.g. sudan_witness posts) →
a single knowledgebase row (one chunk, or a few if the lead is long).
Multi-page *report* absorption is slice 5. The gx ``_context`` asset calls
:func:`ingest_intake_records`; it is SHADOW by default
(``settings.router_context_active``), so landing this is behavior-neutral.

This deliberately does **not** reuse the PDF path's inline
chunk→enrich→embed→build-payload logic (duplicated in ``kb_upsert`` and
``process_manual_document``): that path runs two LLM calls per chunk
(contextualize + extract) to recover fields the intake record already has.
Re-running them here would be exactly the re-extract the slice forbids.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol

from clear_pipeline.defs.knowledgebase.chunks import (
    CHUNK_OVERLAP_TOKENS,
    CHUNK_TOKENS,
    _slice_into_chunks,
)
from clear_pipeline.providers import clear_api

if TYPE_CHECKING:
    from logging import Logger

    from clear_pipeline.providers.intake_record import IntakeRecord


# Matches upsert.py / manual_ingest.py so the context flow throttles identically
# against the client-side RPM guard when a weekly/manual KB run overlaps it.
EMBED_BATCH_SIZE = 128


class _Embedder(Protocol):
    """The slice of ``providers.embedding.EmbeddingProvider`` this module uses —
    narrow enough that a test can pass a fake without the real Voyage client."""

    provider_name: str
    model: str

    def embed(self, texts: list[str], *, input_type: str = "document"): ...


def _record_text(rec: "IntakeRecord") -> str:
    """The item's context text: title and lead, in that order. A routed signal
    has no document body — these two normalized fields are its whole content."""
    parts = [p.strip() for p in (rec.title, rec.lead) if p and p.strip()]
    return "\n\n".join(parts)


def _location_ids(rec: "IntakeRecord") -> list[str]:
    """Resolved location ids for the KB row — the item's specific location if it
    has one, else its country anchors. Reused from the record's extraction; the
    context branch never re-resolves geography."""
    if rec.location_id:
        return [rec.location_id]
    return list(rec.country_ids or [])


def _chunk_input(rec: "IntakeRecord", chunk: dict, embedding: list[float], embedder: _Embedder) -> dict:
    """One ``upsertKnowledgebaseChunks`` chunk row, built from the intake record's
    EXISTING fields (no LLM). ``contextPrefix`` is empty and ``embeddedText`` ==
    ``chunkText``: a short routed signal has no document to contextualize against,
    so there is no prefix to prepend. Figure keys are omitted (text row), matching
    the text-only shape ``process_manual_document`` sends."""
    return {
        "chunkIndex": chunk["chunk_index"],
        "pageStart": chunk["page_start"],
        "pageEnd": chunk["page_end"],
        "chunkText": chunk["text"],
        "contextPrefix": "",
        "embeddedText": chunk["text"],
        "embeddingProvider": embedder.provider_name,
        "embeddingModel": embedder.model,
        "embedding": embedding,
        "locationIds": _location_ids(rec),
        "locationPcodes": [],
        "timeRangeStart": rec.start_date,
        "timeRangeEnd": rec.end_date,
        "eventTypes": [rec.event_type] if rec.event_type else [],
        "needSectors": [],
    }


def _report_id(rec: "IntakeRecord") -> str:
    """The KB dedup key for a routed item: ``<source>:<externalId>``. Re-running
    the router on the same item replaces its KB row (upsert is replace-all per
    report_id), mirroring how the event branch upserts the gold signal row."""
    return f"{rec.source}:{rec.external_id}"


def ingest_intake_records(
    records: list["IntakeRecord"],
    *,
    embedder: _Embedder,
    log: "Logger",
    team_id: str | None = None,
) -> dict:
    """Ingest analysis-/``both``-labelled intake records into the knowledgebase.

    One KB report per record (``<source>:<externalId>``), text = title + lead.
    Embeds every record's chunk text in shared batches, then upserts per record
    (replace-all per report_id). Per-record upsert failures are isolated and
    counted so one bad item never blocks the batch; an embedding-provider outage
    propagates (systematic, retriable at the asset). Returns a summary:
    ``{records_ingested, chunks_inserted, skipped, failed}``.
    """
    # Build chunks per record first; skip items with nothing to ingest.
    prepared: list[tuple[IntakeRecord, str, list[dict]]] = []
    skipped = 0
    for rec in records:
        text = _record_text(rec)
        if not text:
            log.warning(
                "[context] %s:%s has no title/lead text — skipping",
                rec.source, rec.external_id,
            )
            skipped += 1
            continue
        if not rec.published_at:
            # clear-api's KB row requires a publishedAt (the citation date). A
            # routed signal normally carries the bronze publishedAt; a missing one
            # is a data problem, not something to invent.
            log.warning(
                "[context] %s:%s has no published_at — skipping",
                rec.source, rec.external_id,
            )
            skipped += 1
            continue
        chunks = _slice_into_chunks(
            [{"page_num": 1, "text": text}],
            chunk_tokens=CHUNK_TOKENS,
            overlap_tokens=CHUNK_OVERLAP_TOKENS,
        )
        if not chunks:
            skipped += 1
            continue
        prepared.append((rec, _report_id(rec), chunks))

    if not prepared:
        return {"records_ingested": 0, "chunks_inserted": 0, "skipped": skipped, "failed": 0}

    # Embed every chunk's text in order, batched across records.
    flat_texts = [c["text"] for _, _, chunks in prepared for c in chunks]
    embeddings: list[list[float]] = []
    for i in range(0, len(flat_texts), EMBED_BATCH_SIZE):
        batch = flat_texts[i : i + EMBED_BATCH_SIZE]
        embeddings.extend(r.embedding for r in embedder.embed(batch, input_type="document"))
    if len(embeddings) != len(flat_texts):
        raise RuntimeError(
            f"context embedding count mismatch: got {len(embeddings)} for {len(flat_texts)} chunks",
        )

    # Upsert per record (replace-all per report_id). Isolate per-record failures.
    emb = iter(embeddings)
    records_ingested = 0
    chunks_inserted = 0
    failed = 0
    for rec, report_id, chunks in prepared:
        chunk_inputs = [_chunk_input(rec, c, next(emb), embedder) for c in chunks]
        try:
            result = clear_api.upsert_knowledgebase_chunks(
                report_id=report_id,
                report_title=rec.title or f"{rec.source} {rec.external_id}",
                source_url=rec.url or "",
                # The bronze raw object this item was absorbed from — provenance,
                # not a PDF. Empty when the record carries no retained input.
                s3_key=(rec.signal_input or {}).get("rawS3Key") or "",
                published_at=rec.published_at,
                chunks=chunk_inputs,
                team_id=team_id,
            )
        except clear_api.ClearApiError as exc:
            log.warning("[context] upsert failed for %s — skipping: %s", report_id, exc)
            failed += 1
            continue
        records_ingested += 1
        chunks_inserted += int(result["chunksInserted"])

    return {
        "records_ingested": records_ingested,
        "chunks_inserted": chunks_inserted,
        "skipped": skipped,
        "failed": failed,
    }
