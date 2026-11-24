"""Context-branch ingest for router-routed intake records (C-1445 slice 4).

The ingestion router (``gx_pipeline`` ``_route``) labels each
:class:`~clear_pipeline.providers.intake_record.IntakeRecord`
``occurrence`` / ``analysis`` / ``both``. Analysis- and ``both``-labelled
records have a home in the **context** pipeline — the knowledgebase.

Unlike the weekly ReliefWeb path and manual uploads, these items are **not
PDFs** and must **not** be re-parsed or re-extracted: the record already
carries its normalized text (title + lead) and its extraction (event span,
and — since classification now runs before the router, C-1445 slice 4 —
``event_type``). This module maps that record straight into a knowledgebase
chunk and embeds it, reusing the same ``upsert_knowledgebase_chunks`` write
every other KB path ends in — so a ``both`` item reaches context and events
off the *one* record, with no second parse (design §3, §5.2).

**Locations.** A routed signal (e.g. sudan_witness) often has coordinates but
no resolved ``location_id`` at the fork (``_geo`` runs on the event branch,
downstream). So when the record has only coordinates, this module
reverse-geocodes them through LocationIQ (``providers.nominatim.reverse``) and
resolves the admin-1 (state) and admin-2 (district) names to clear-api location
ids — otherwise location-scoped KB search would miss the chunk. Best-effort:
a disabled/limited geocoder leaves the chunk with whatever ids the record
already had.

**Retries.** Embedding and the KB upsert are wrapped in a bounded retry so a
transient provider/transport hiccup does not drop the write. A 4xx from
clear-api (``ClearApiError``) is a permanent payload error and is not retried.
Residual gap (tracked for the enable-context work): a write that still fails
after retries is not persisted as pending, so — because the bronze skip keys
off the *event* branch's push state — a ``both`` row whose event push succeeded
will not be revisited on the next poll. A persisted context-delivery marker
would close that; the retry loop handles the common (transient) case.

**Scope (slice 4):** short routed *signals* → a single knowledgebase row (one
chunk, or a few if the lead is long). Multi-page *report* absorption is slice 5.
The gx ``_context`` asset calls :func:`ingest_intake_records`; it is SHADOW by
default (``settings.router_context_active``), so landing this is behavior-neutral.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Callable, Protocol, TypeVar

from clear_pipeline.defs.knowledgebase.chunks import (
    CHUNK_OVERLAP_TOKENS,
    CHUNK_TOKENS,
    _slice_into_chunks,
)
from clear_pipeline.providers import clear_api, nominatim

if TYPE_CHECKING:
    from logging import Logger

    from clear_pipeline.providers.intake_record import IntakeRecord

_T = TypeVar("_T")

# Matches upsert.py / manual_ingest.py so the context flow throttles identically
# against the client-side RPM guard when a weekly/manual KB run overlaps it.
EMBED_BATCH_SIZE = 128

# Bounded retry for transient embedding / upsert failures.
_RETRY_ATTEMPTS = 3
_RETRY_BASE_DELAY_S = 0.5
# Indirection so tests can neutralize backoff without real sleeps.
_SLEEP = time.sleep


class _Embedder(Protocol):
    """The slice of ``providers.embedding.EmbeddingProvider`` this module uses —
    narrow enough that a test can pass a fake without the real Voyage client."""

    provider_name: str
    model: str

    def embed(self, texts: list[str], *, input_type: str = "document"): ...


def _retry(fn: Callable[[], _T], *, what: str, log: "Logger") -> _T:
    """Call ``fn``, retrying transient failures with exponential backoff.

    A ``ClearApiError`` (4xx — the payload is wrong) is permanent and re-raised
    immediately; anything else (transport hiccup, provider 5xx, rate limit) is
    retried up to ``_RETRY_ATTEMPTS`` times. The final failure propagates."""
    last: Exception | None = None
    for attempt in range(1, _RETRY_ATTEMPTS + 1):
        try:
            return fn()
        except clear_api.ClearApiError:
            raise  # permanent client error — retrying can't help
        except Exception as exc:  # noqa: BLE001 — transient; retry then propagate
            last = exc
            if attempt < _RETRY_ATTEMPTS:
                delay = _RETRY_BASE_DELAY_S * (2 ** (attempt - 1))
                log.warning(
                    "[context] %s failed (attempt %d/%d): %s — retrying in %.1fs",
                    what, attempt, _RETRY_ATTEMPTS, exc, delay,
                )
                _SLEEP(delay)
            else:
                log.warning("[context] %s failed after %d attempts: %s", what, _RETRY_ATTEMPTS, exc)
    assert last is not None  # loop runs at least once
    raise last


def _record_text(rec: "IntakeRecord") -> str:
    """The item's context text: title and lead, in that order. A routed signal
    has no document body — these two normalized fields are its whole content."""
    parts = [p.strip() for p in (rec.title, rec.lead) if p and p.strip()]
    return "\n\n".join(parts)


def _coords_to_location_ids(lat: float, lng: float, log: "Logger") -> list[str]:
    """Reverse-geocode a coordinate to its admin-2 (district) and admin-1 (state)
    clear-api location ids via LocationIQ. Returns finest-first, best-effort:
    an empty list when the geocoder is disabled/limited or nothing resolves."""
    try:
        res = nominatim.reverse(lat, lng)
    except Exception as exc:  # noqa: BLE001 — geocoder is best-effort, never fatal
        log.warning("[context] reverse geocode failed for %s,%s: %s", lat, lng, exc)
        return []
    if not res:
        return []
    addr = res.get("address") or {}
    # Nominatim/LocationIQ admin naming → clear-api admin levels (1=state, 2=district).
    a2 = addr.get("county") or addr.get("state_district") or addr.get("district")
    a1 = addr.get("state") or addr.get("region")
    ids: list[str] = []
    for name, level in ((a2, 2), (a1, 1)):
        if not name:
            continue
        try:
            lid = clear_api.resolve_location(name=name, admin_level=level)
        except clear_api.ClearApiError:
            raise
        except Exception as exc:  # noqa: BLE001 — a transport hiccup is not fatal
            log.warning("[context] resolve_location hiccup for %s (L%d): %s", name, level, exc)
            lid = None
        if lid and lid not in ids:
            ids.append(lid)
    return ids


def _location_ids(rec: "IntakeRecord", log: "Logger") -> list[str]:
    """Resolved location ids for the KB row. Prefers the record's own resolved
    location; otherwise reverse-geocodes its coordinates to admin-1/2 (the usual
    case for routed signals, which carry lat/lng but no resolved id at the fork);
    always appends the record's country anchors so country-scoped search still
    hits. Deduped, finest-first."""
    ids: list[str] = []
    if rec.location_id:
        ids.append(rec.location_id)
    elif rec.lat is not None and rec.lng is not None:
        ids.extend(_coords_to_location_ids(rec.lat, rec.lng, log))
    for cid in rec.country_ids or []:
        if cid not in ids:
            ids.append(cid)
    return ids


def _chunk_input(rec: "IntakeRecord", chunk: dict, embedding: list[float],
                 embedder: _Embedder, location_ids: list[str]) -> dict:
    """One ``upsertKnowledgebaseChunks`` chunk row, built from the intake record's
    EXISTING fields (no LLM). ``contextPrefix`` is empty and ``embeddedText`` ==
    ``chunkText``: a short routed signal has no document to contextualize against.
    Figure keys are omitted (text row), matching the text-only shape
    ``process_manual_document`` sends."""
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
        "locationIds": location_ids,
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

    One KB report per record (``<source>:<externalId>``), text = title + lead,
    locations resolved per :func:`_location_ids`. Embeds every record's chunk
    text in shared batches (with retry), then upserts per record (replace-all per
    report_id, with retry). Per-record upsert failures are isolated and counted so
    one bad item never blocks the batch. Returns a summary:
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

    # Embed every chunk's text in order, batched across records (retry transient).
    flat_texts = [c["text"] for _, _, chunks in prepared for c in chunks]
    embeddings: list[list[float]] = []
    for i in range(0, len(flat_texts), EMBED_BATCH_SIZE):
        batch = flat_texts[i : i + EMBED_BATCH_SIZE]
        results = _retry(
            lambda b=batch: embedder.embed(b, input_type="document"),
            what="embedding batch", log=log,
        )
        embeddings.extend(r.embedding for r in results)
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
        location_ids = _location_ids(rec, log)
        chunk_inputs = [_chunk_input(rec, c, next(emb), embedder, location_ids) for c in chunks]
        try:
            result = _retry(
                lambda rid=report_id, ci=chunk_inputs, r=rec: clear_api.upsert_knowledgebase_chunks(
                    report_id=rid,
                    report_title=r.title or f"{r.source} {r.external_id}",
                    source_url=r.url or "",
                    # The bronze raw object this item was absorbed from — provenance,
                    # not a PDF. Empty when the record carries no retained input.
                    s3_key=(r.signal_input or {}).get("rawS3Key") or "",
                    published_at=r.published_at,
                    chunks=ci,
                    team_id=team_id,
                ),
                what=f"upsert {report_id}", log=log,
            )
        except Exception as exc:  # noqa: BLE001 — one bad record, not the batch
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
