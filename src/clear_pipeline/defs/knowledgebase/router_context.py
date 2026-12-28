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
downstream). So when the record has only coordinates, this module reverse-geocodes
them to admin-1 (state) / admin-2 (district) CLEAR location ids via the shared
``providers.geoparser.location_ids_from_coords`` helper — otherwise location-scoped
KB search would miss the chunk. Best-effort: a disabled/limited geocoder leaves the
chunk with whatever ids the record already had.

**Retries.** Embedding and the KB upsert are wrapped in a bounded retry so a
transient provider/transport hiccup does not drop the write. A 4xx from
clear-api (``ClearApiError``) is a permanent payload error and is not retried.
Residual gap (tracked for the enable-context work): a write that still fails
after retries is not persisted as pending, so — because the bronze skip keys
off the *event* branch's push state — a ``both`` row whose event push succeeded
will not be revisited on the next poll. A persisted context-delivery marker
would close that; the retry loop handles the common (transient) case.

**Scope.** Two record shapes now share this ingest:
  * a short routed *signal* (sudan_witness, …) → a single KB row from its
    title+lead (C-1445 slice 4), and
  * a *document segment* (ReliefWeb, manual — C-1661 slice 5) that carries its own
    parsed chunks, so the PDF is never re-parsed here; a report's segments share
    one ``report_id`` and are upserted together (see :func:`ingest_intake_records`).
**Figures.** A document segment also carries its figure crops (``rec.images`` —
already cropped + stored upstream by the absorber). When ``KB_CAPTURE_FIGURES`` is
set, after a report's text upsert this module transcribes those crops, upserts the
report's ``report_figures`` under the SAME ``report_id`` the chunks use
(``figure_capture.capture_report_figures``), and merges them into the KB **inline**
(``merge_report_figures_to_kb``) so they're searchable immediately (C-1661 retired
the standalone weekly sync; this path owns the live merge). Off (the default),
capture is skipped.
**Datapoints + aggregation.** For document reports it also extracts datapoints
(reusing the weekly 6-domain extractor) and, after the batch, refreshes clear-api's
four-tier aggregation once per country touched (reusing the weekly rollup — the
weekly ``kb_fetch_sensor`` that triggered it is retired). The gx ``_context`` asset calls
:func:`ingest_intake_records`; it is SHADOW by default
(``settings.router_context_active``), so landing this is behavior-neutral.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Callable, Protocol, TypeVar

from clear_pipeline.defs.knowledgebase import (
    document_datapoints,
    document_enrich,
    figure_capture,
)
from clear_pipeline.defs.knowledgebase.chunks import (
    CHUNK_OVERLAP_TOKENS,
    CHUNK_TOKENS,
    _slice_into_chunks,
)
from clear_pipeline.providers import clear_api, geoparser

if TYPE_CHECKING:
    from logging import Logger

    from clear_pipeline.providers.intake_record import IntakeRecord

_T = TypeVar("_T")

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


def _chunks_for(rec: "IntakeRecord") -> list[dict]:
    """The chunks to embed for a record. A **document segment** carries its own
    parsed chunks (the absorber already chunked the PDF — no re-parse, no
    re-chunk), so use them verbatim. A **routed signal** has no body; chunk its
    title+lead as before (one row, or a few if the lead is long). Each chunk is
    ``{chunk_index, page_start, page_end, text}``; the report-level upsert
    renumbers ``chunk_index`` across a document's segments."""
    if rec.chunks:
        return rec.chunks
    text = _record_text(rec)
    if not text:
        return []
    return _slice_into_chunks(
        [{"page_num": 1, "text": text}],
        chunk_tokens=CHUNK_TOKENS,
        overlap_tokens=CHUNK_OVERLAP_TOKENS,
    )


def _location_ids(rec: "IntakeRecord", log: "Logger") -> list[str]:
    """Resolved location ids for the KB row. Prefers the record's own resolved
    location; otherwise reverse-geocodes its coordinates to admin-1/2 (the usual
    case for routed signals, which carry lat/lng but no resolved id at the fork)
    via the shared geoparser helper; always appends the record's country anchors
    so country-scoped search still hits. Deduped, finest-first."""
    ids: list[str] = []
    if rec.location_id:
        ids.append(rec.location_id)
    elif rec.lat is not None and rec.lng is not None:
        ids.extend(geoparser.location_ids_from_coords(rec.lat, rec.lng, log=log))
    for cid in rec.country_ids or []:
        if cid not in ids:
            ids.append(cid)
    return ids


def _chunk_input(rec: "IntakeRecord", chunk: dict, chunk_index: int, embedding: list[float],
                 embedder: _Embedder, location_ids: list[str]) -> dict:
    """One ``upsertKnowledgebaseChunks`` chunk row. ``chunk_index`` is passed in
    (not read from the chunk) because a document report's segments merge into one
    report-level upsert and their per-segment indices are renumbered contiguously.

    Two chunk shapes feed this. A **document** chunk that was enriched
    (``document_enrich``) carries its ``context_prefix`` / ``embedded_text`` and an
    ``enriched`` block (the extracted locations / time / event types / need
    sectors) — the same treatment the weekly ``kb_enriched_chunks`` gave it. A
    light **signal** chunk has none of that (no document to contextualize): its
    ``contextPrefix`` is empty, ``embeddedText`` == ``chunkText``, and it falls back
    to the record's existing fields. Figure keys are omitted (text row)."""
    enriched = chunk.get("enriched")
    if enriched is not None:
        location_ids = list(enriched["location_ids"])
        for cid in rec.country_ids or []:  # keep country anchors so country search still hits
            if cid not in location_ids:
                location_ids.append(cid)
        location_pcodes = enriched["location_pcodes"]
        time_start, time_end = enriched["time_range_start"], enriched["time_range_end"]
        event_types = enriched["event_types"]
        need_sectors = enriched["need_sectors"]
    else:
        location_pcodes = []
        time_start, time_end = rec.start_date, rec.end_date
        event_types = [rec.event_type] if rec.event_type else []
        need_sectors = []
    return {
        "chunkIndex": chunk_index,
        "pageStart": chunk["page_start"],
        "pageEnd": chunk["page_end"],
        "chunkText": chunk["text"],
        "contextPrefix": chunk.get("context_prefix", ""),
        "embeddedText": chunk.get("embedded_text") or chunk["text"],
        "embeddingProvider": embedder.provider_name,
        "embeddingModel": embedder.model,
        "embedding": embedding,
        "locationIds": location_ids,
        "locationPcodes": location_pcodes,
        "timeRangeStart": time_start,
        "timeRangeEnd": time_end,
        "eventTypes": event_types,
        "needSectors": need_sectors,
    }


def _cap_report_chunks(
    prepared: list[tuple["IntakeRecord", str, list[dict]]], limit: int, log: "Logger",
) -> list[tuple["IntakeRecord", str, list[dict]]]:
    """Truncate each report's chunks to ``limit`` ACROSS its segments (the weekly
    ``KB_MAX_CHUNKS_PER_REPORT`` guard, applied report-level). The report's segments
    appear as separate ``prepared`` entries sharing one report_id; keep the first
    ``limit`` chunks in document order and drop the rest, so a huge report can't fan
    out into unbounded enrich/embed calls. Signals (one chunk) never hit it."""
    used: dict[str, int] = {}
    out: list[tuple[IntakeRecord, str, list[dict]]] = []
    for rec, rid, chunks in prepared:
        remaining = limit - used.get(rid, 0)
        capped = chunks[:remaining] if remaining < len(chunks) else chunks
        if len(capped) < len(chunks):
            log.warning(
                "[context] report %s exceeds KB_MAX_CHUNKS_PER_REPORT (%d) — truncating",
                rid, limit,
            )
        used[rid] = used.get(rid, 0) + len(capped)
        out.append((rec, rid, capped))
    return out


def _enrich_reports(
    prepared: list[tuple["IntakeRecord", str, list[dict]]],
    deps: "document_enrich.EnrichDeps", workers: int, log: "Logger", budget=None,
) -> list[tuple["IntakeRecord", str, list[dict]]]:
    """Enrich each DOCUMENT report's chunks, up to ``workers`` reports in parallel.
    The per-chunk LLM calls dominate the context branch and are independent across
    reports (the LLM provider is thread-safe; each report stays sequential INSIDE
    enrich_chunks to keep the contextualization prompt-cache warm). A routed signal
    (no ``doc_text``) passes through untouched. A report whose enrichment raises
    falls back to its light chunks — one report can't abort the batch. Input order
    is preserved."""
    def one(item: "tuple[IntakeRecord, str, list[dict]]") -> "tuple[IntakeRecord, str, list[dict]]":
        rec, rid, chunks = item
        if not rec.doc_text:
            return item
        if budget is not None and not budget.allow_more_spend():
            log.warning(
                "[context] run budget reached ($%.4f of $%.2f cap) — skipping enrich for %s, "
                "embedding its light chunks; re-run to finish",
                budget.spent, budget.cap, rid,
            )
            return item
        try:
            return (rec, rid, document_enrich.enrich_chunks(
                rec.doc_text, chunks, report_id=rid, deps=deps, log=log))
        except Exception as exc:  # noqa: BLE001 — isolate per-report; fall back to light
            log.warning("[context] enrich failed for %s — using light chunks: %s", rid, exc)
            return item

    doc_count = sum(1 for rec, _, _ in prepared if rec.doc_text)
    if workers <= 1 or doc_count <= 1:
        return [one(item) for item in prepared]
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=min(workers, doc_count)) as pool:
        return list(pool.map(one, prepared))


_SEGMENT_SUFFIX = "#s"


def _report_id(rec: "IntakeRecord") -> str:
    """The KB dedup key. Re-running the router on the same item replaces its KB
    row (upsert is replace-all per report_id), mirroring how the event branch
    upserts the gold signal row.

    A **routed signal** keys as ``<source>:<externalId>``. A **document segment**
    keys at *report* level by the source's **native report id** — the id the
    source's existing KB rows already use — so the routed upsert REPLACES them
    instead of creating a duplicate KB report (C-1661 cutover). For ReliefWeb the
    weekly path keys both its KB chunks (``upsert.py``) and ``report_figures``
    (``figures.py``) by the bare ReliefWeb id, so the gx path must too.

    Recover that native id from the segment's ``external_id``: strip the ``#s<i>``
    suffix, then strip the ``<source>:`` prefix that ``segment_external_id`` added.
    Two shapes reach here and both normalize to the same native id — the factory
    rebuilds it source-prefixed and per-segment (``reliefweb:rw-1#s0`` → ``rw-1``),
    while a record straight from the absorber / :meth:`IntakeRecord.from_segment`
    carries the bare report id already (``rw-1`` → ``rw-1``).

    (A future document source whose native report id carries its own namespace —
    e.g. manual upload's content-addressed ``<source>:<sha>`` — reconciles its KB
    key convention when it is wired to the router; only ReliefWeb is live today.)"""
    if rec.segment_index is not None:
        base = rec.external_id.rsplit(_SEGMENT_SUFFIX, 1)[0]
        prefix = f"{rec.source}:"
        return base[len(prefix):] if base.startswith(prefix) else base
    prefix = f"{rec.source}:"
    return f"{prefix}{rec.external_id.removeprefix(prefix)}"


def ingest_intake_records(
    records: list["IntakeRecord"],
    *,
    embedder: _Embedder,
    log: "Logger",
    team_id: str | None = None,
) -> dict:
    """Ingest analysis-/``both``-labelled intake records into the knowledgebase.

    A routed signal is one KB report (``<source>:<externalId>``), text = title +
    lead. A **document segment** carries its own parsed chunks and its
    ``external_id`` is the *document's* id, so a report's several segments share
    one ``report_id`` — they are **grouped and upserted together** (replace-all
    per report_id would otherwise let the last segment overwrite the rest), their
    ``chunk_index`` renumbered contiguously across the report. Embeds every chunk
    in shared batches (retry), then upserts per report (retry). Per-report upsert
    failures are isolated and counted. Returns a summary:
    ``{records_ingested, chunks_inserted, skipped, failed}``.

    Figure crops a document segment carries (``rec.images``) are transcribed and
    upserted to ``report_figures`` after a report's text upsert, **only** when
    ``KB_CAPTURE_FIGURES`` is set (``figure_capture``); the summary's
    ``figures_captured`` counts them. Off (the default), capture is skipped — the
    returned summary is unchanged but for ``figures_captured: 0``.
    """
    # Build chunks per record first; skip items with nothing to ingest.
    prepared: list[tuple[IntakeRecord, str, list[dict]]] = []
    skipped = 0
    for rec in records:
        chunks = _chunks_for(rec)
        if not chunks:
            log.warning(
                "[context] %s:%s has no text — skipping",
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
        prepared.append((rec, _report_id(rec), chunks))

    if not prepared:
        return {"records_ingested": 0, "chunks_inserted": 0, "skipped": skipped,
                "failed": 0, "figures_captured": 0, "figures_merged": 0,
                "datapoints_extracted": 0, "countries_aggregated": 0,
                "budget_spent_usd": 0.0, "budget_cap_usd": 0.0, "budget_stopped": False,
                "stored_ids": []}

    # Enrich a DOCUMENT report's chunks (context prefix + extracted params), reusing
    # the weekly enrich functions over the carried chunks — so the context branch
    # embeds the contextualized ``embedded_text`` and tags the same params the
    # weekly ``kb_enriched_chunks`` did. Build the (context/extraction) deps ONCE
    # and only when the batch has a document; a routed-signal-only batch keeps the
    # light title+lead chunks untouched.
    has_documents = any(r.doc_text for r, _, _ in prepared)
    guardrails = None
    budget = None
    if has_documents:
        # Cap each report's chunks (across its segments) to KB_MAX_CHUNKS_PER_REPORT
        # BEFORE enrich + embed — the same cost guard the weekly enrich applies, so a
        # huge report (or a lowered ceiling) can't fan out into unbounded model calls.
        from clear_pipeline.providers.guardrails import RunBudget, load_guardrails

        guardrails = load_guardrails()
        budget = RunBudget(guardrails.max_cost_usd_per_run)
        prepared = _cap_report_chunks(prepared, guardrails.max_chunks_per_report, log)
    enrich_deps = document_enrich.build_enrich_deps(log, budget=budget) if has_documents else None
    if enrich_deps is not None and guardrails is not None:
        # Parallelize across reports (bounded): the per-chunk enrich is the context
        # branch's dominant cost and is independent per report. Each report also
        # reuses a prior run's enrichment via the S3 cache in build_enrich_deps, so
        # a resume after a mid-run failure skips the reports it already enriched.
        prepared = _enrich_reports(prepared, enrich_deps, guardrails.enrich_concurrency, log, budget=budget)

    # Group by report_id (first-seen order). A routed signal's external_id is
    # unique, so its group is a singleton and the flow is byte-identical to before;
    # a document's segments collect under one report_id.
    groups: dict[str, list[tuple[IntakeRecord, list[dict]]]] = {}
    order: list[str] = []
    for rec, report_id, chunks in prepared:
        if report_id not in groups:
            groups[report_id] = []
            order.append(report_id)
        groups[report_id].append((rec, chunks))

    # Embed every chunk in order (groups → members → chunks), batched; the upsert
    # loop consumes the embeddings in the same order. A document chunk embeds its
    # CONTEXTUALIZED ``embedded_text`` (context prefix + chunk) when enriched; a
    # light (signal) chunk embeds its raw text.
    flat_texts = [
        c.get("embedded_text") or c["text"]
        for rid in order for _, chunks in groups[rid] for c in chunks
    ]
    # Batch by the provider's TOKEN budget, not just a fixed count. A document's
    # contextualized chunks are large, so a 128-count batch can blow past voyage's
    # 120k-token per-call cap — which voyage rejects wholesale, failing the step
    # (observed on dev: a batch summed to 131k tokens). Reuse the weekly path's
    # token-aware batcher so the context branch batches identically (count AND
    # token cap), instead of the naive count-only slice.
    from clear_pipeline.defs.knowledgebase.upsert import _embedding_batches

    embeddings: list[list[float]] = []
    for batch in _embedding_batches([{"embedded_text": t} for t in flat_texts], embedder):
        texts = [e["embedded_text"] for e in batch]
        results = _retry(
            lambda b=texts: embedder.embed(b, input_type="document"),
            what="embedding batch", log=log,
        )
        embeddings.extend(r.embedding for r in results)
    if len(embeddings) != len(flat_texts):
        raise RuntimeError(
            f"context embedding count mismatch: got {len(embeddings)} for {len(flat_texts)} chunks",
        )

    # Figure capture is opt-in (KB_CAPTURE_FIGURES): build the vision/enrichment/S3
    # deps ONCE for the whole batch, only when enabled, so the shadow/text path
    # never touches that stack.
    figure_deps = figure_capture.build_figure_deps(log) if figure_capture.figures_enabled() else None

    # Datapoint extraction (reused 6-domain weekly extractor) runs for DOCUMENT
    # reports only (``has_documents``, computed above). Build the deps (the
    # datapoints LLM provider) ONCE; a routed-signal-only batch never touches the
    # datapoint stack. Aggregation stays the separate country-level rollup asset.
    datapoint_deps = (
        document_datapoints.build_datapoint_deps(log)
        if has_documents and document_datapoints.datapoints_enabled()
        else None
    )

    # Upsert per report (replace-all per report_id). Isolate per-report failures.
    emb = iter(embeddings)
    records_ingested = 0
    chunks_inserted = 0
    failed = 0
    stored_ids: list[str] = []
    figures_captured = 0
    figures_merged = 0
    datapoints_extracted = 0
    # Countries touched this batch → their extraction summaries (which carry
    # reporting_period_end), for the per-country aggregation back-half after the loop.
    agg_by_country: dict[str, list[dict]] = {}
    countries_aggregated = 0
    for report_id in order:
        members = groups[report_id]
        head = members[0][0]
        # Build the report's chunk rows across its segments, renumbering index
        # contiguously; each row keeps its OWNING record's locations/time/type.
        chunk_inputs: list[dict] = []
        for rec, chunks in members:
            location_ids = _location_ids(rec, log)
            for c in chunks:
                chunk_inputs.append(
                    _chunk_input(rec, c, len(chunk_inputs), next(emb), embedder, location_ids)
                )
        try:
            result = _retry(
                lambda rid=report_id, ci=chunk_inputs, h=head: clear_api.upsert_knowledgebase_chunks(
                    report_id=rid,
                    report_title=h.title or f"{h.source} {h.external_id}",
                    source_url=h.url or "",
                    # The bronze raw object this item was absorbed from — provenance,
                    # not a PDF. Empty when the record carries no retained input.
                    s3_key=(h.signal_input or {}).get("rawS3Key") or "",
                    published_at=h.published_at,
                    chunks=ci,
                    team_id=team_id,
                ),
                what=f"upsert {report_id}", log=log,
            )
        except Exception as exc:  # noqa: BLE001 — one bad report, not the batch
            log.warning("[context] upsert failed for %s — skipping: %s", report_id, exc)
            failed += len(members)
            continue
        stored_ids.extend(rec.external_id for rec, _ in members)
        records_ingested += len(members)
        chunks_inserted += int(result["chunksInserted"])

        # Figure back-half: transcribe + upsert this report's crops under the SAME
        # report_id the chunks used, then merge them into the KB inline so they're
        # searchable now (C-1661 retired the weekly sync). After the text upsert, so
        # its replace-all can't wipe the figure rows. Both capture and merge are
        # best-effort — crops persist in report_figures either way.
        if figure_deps is not None:
            images = [img for rec, _ in members for img in rec.images]
            if images:
                written, figures_input = figure_capture.capture_report_figures(
                    report_id=report_id,
                    report_title=head.title or f"{head.source} {head.external_id}",
                    source_url=head.url or "",
                    images=images,
                    deps=figure_deps,
                    log=log,
                )
                figures_captured += written
                if figures_input:
                    from clear_pipeline.defs.knowledgebase.upsert import (
                        _normalize_figure_input,
                        merge_report_figures_to_kb,
                    )
                    try:
                        figures_merged += merge_report_figures_to_kb(
                            report_id=report_id,
                            report_title=head.title or f"{head.source} {head.external_id}",
                            source_url=head.url or "",
                            # Same bronze raw object the text upsert used (above).
                            report_s3_key=(head.signal_input or {}).get("rawS3Key") or "",
                            published_at=head.published_at,
                            figures=[_normalize_figure_input(f) for f in figures_input],
                            # Same embedder as the report's text chunks — one coherent index.
                            embedder=embedder,
                            team_id=team_id,
                        )
                    except Exception as exc:  # noqa: BLE001 — merge best-effort; crops persist in report_figures
                        log.warning(
                            "[context] figure→KB merge failed for %s (crops remain in "
                            "report_figures; recover via a manual reliefweb_weekly_figure_kb_sync "
                            "run): %s",
                            report_id, exc,
                        )

        # Datapoint back-half: reuse the weekly 6-domain extraction over the carried
        # doc_text, keyed by the same bare report_id (so it coincides with the weekly
        # report_datapoints rows). Document reports only, best-effort. Per-country
        # aggregation runs after the loop (grouped below).
        if datapoint_deps is not None and head.doc_text and (budget is None or budget.allow_more_spend()):
            summary = document_datapoints.extract_report_datapoints(
                head, report_id=report_id, deps=datapoint_deps, log=log,
            )
            if budget is not None and summary is not None and not summary.get("reused"):
                from clear_pipeline.llm_telemetry import charge

                charge(budget, getattr(datapoint_deps, "llm", None), role="datapoints")
            if summary is not None:
                # Non-None = the report has stored datapoints (fresh summary or the
                # reused marker). Both re-key the country into the aggregation so a
                # rerun recomputes from stored rows (C-1661 P1); only fresh writes
                # count. A report with no resolved country can't be keyed — skip it,
                # never default a country.
                if not summary.get("reused"):
                    datapoints_extracted += 1
                iso3 = head.country_iso3
                if iso3:
                    # Fresh summaries carry reporting_period_end (widens the window);
                    # the reused marker carries none but keeps the batch non-empty.
                    agg_by_country.setdefault(iso3, []).append(summary)
                else:
                    log.warning(
                        "[context] %s has datapoints but no country_iso3 — "
                        "excluding it from the aggregation refresh", report_id,
                    )

    # Aggregation back-half: refresh clear-api's four-tier rollup once per country
    # touched this batch, reusing the weekly kb_datapoint_aggregations function
    # (C-1661 retired the kb_fetch_sensor that triggered it). Best-effort per country.
    # Lazy import — the aggregate module pulls dagster + runs load_dotenv at import.
    if agg_by_country:
        from clear_pipeline.defs.knowledgebase.datapoints_aggregate import (
            refresh_country_datapoint_aggregation,
        )
        for iso3, batch in agg_by_country.items():
            try:
                refresh_country_datapoint_aggregation(iso3, batch, log)
                countries_aggregated += 1
            except Exception as exc:  # noqa: BLE001 — aggregation never breaks the context write
                log.warning("[context] aggregation refresh failed for %s: %s", iso3, exc)

    return {
        "records_ingested": records_ingested,
        "chunks_inserted": chunks_inserted,
        "skipped": skipped,
        "failed": failed,
        "stored_ids": stored_ids,
        "figures_captured": figures_captured,
        "figures_merged": figures_merged,
        "datapoints_extracted": datapoints_extracted,
        "countries_aggregated": countries_aggregated,
        "budget_spent_usd": round(budget.spent, 6) if budget is not None else 0.0,
        "budget_cap_usd": budget.cap if budget is not None else 0.0,
        "budget_stopped": bool(budget is not None and not budget.allow_more_spend()),
    }
