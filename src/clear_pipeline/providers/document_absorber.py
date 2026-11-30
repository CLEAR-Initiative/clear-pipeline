"""The **document absorber** — a ``KbRawDocument`` report → sectioned
``IntakeRecord``s (C-1661 slice 1).

This is the pre-router front-end for any *document* source: it turns a fetched
report into the router's input, fanning the report out into one intake record per
segment. It is written against the source-neutral ``KbConnector`` contract
(``KbRawDocument``), not ReliefWeb, so the same absorber serves ReliefWeb's polled
fetch and manual upload's staged push (plan §5.1, §6).

The composition, per report:

    read_pdf ─► extract_pages ─┐                (text, per attachment)
    read_pdf ─► crop_pdf ──────┤ concatenated with ONE shared page offset
                               ▼
      chunk_pages ─► segments_for(label → group → attach images) ─► from_segment

A report may stage several PDF attachments (sharing ``report_id``); their pages
are concatenated in order under a single ``offset`` advanced per attachment, and
that same ``offset`` is handed to the figure crop, so a figure's page number
lines up with the chunk pages it sits on — exactly the alignment the legacy
``kb_pdf_text`` / ``kb_figures`` assets keep (figures on a text-free page attach
to no segment and fall away; that edge is validated at cutover, plan §6).

All I/O is injected (``read_pdf``, ``extract_pages``, ``crop_pdf``, ``chunker``,
``classify``) so the orchestration — concatenation, offset bookkeeping, fan-out,
error isolation — is unit-tested without S3, pdfplumber or an LLM. The Dagster
asset (slice 4) binds the real seams: S3 reads, the isolated ``extract_pages``
worker, ``document.crop_pdf_bytes`` closed over an S3 figure store, and the
default router classifier.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING

from clear_pipeline.providers.document import (
    Chunk,
    ChunkClassifier,
    ImageRef,
    chunk_pages,
    segments_for,
)
from clear_pipeline.providers.intake_record import IntakeRecord

if TYPE_CHECKING:
    from logging import Logger

    from clear_pipeline.providers.kb_sources import KbRawDocument
    from clear_pipeline.providers.llm import LLMProvider

# Reads a staged PDF's bytes by its S3 key.
PdfReader = Callable[[str], bytes]
# Extracts one dict per non-blank page: {page_num (physical, 1-based), text}.
PageExtractor = Callable[[bytes], list[dict]]
# Crops a PDF's figures at a page offset, deduping via the shared hash set;
# returns (image refs, n_nonempty_pages). None disables figure capture.
PdfCropper = Callable[[bytes, int, set[str]], "tuple[list[ImageRef], int]"]
# Pages → chunks; injected so tests control chunk boundaries without tiktoken.
Chunker = Callable[..., "list[Chunk]"]

CHUNK_TOKENS = 800
CHUNK_OVERLAP_TOKENS = 100


def absorb_report(
    attachments: Sequence["KbRawDocument"],
    *,
    read_pdf: PdfReader,
    extract_pages: PageExtractor,
    crop_pdf: PdfCropper | None = None,
    classify: ChunkClassifier | None = None,
    llm: "LLMProvider | None" = None,
    chunker: Chunker = chunk_pages,
    chunk_tokens: int = CHUNK_TOKENS,
    overlap_tokens: int = CHUNK_OVERLAP_TOKENS,
    log: "Logger | None" = None,
) -> list[IntakeRecord]:
    """Absorb one report (its attachments share a ``report_id``) into one intake
    record per routable segment. Returns ``[]`` for no attachments or no
    extractable text. Per-attachment best-effort: a PDF that fails to read or
    crop contributes nothing rather than aborting the report."""
    if not attachments:
        return []
    head = attachments[0]

    all_pages: list[dict] = []
    all_images: list[ImageRef] = []
    seen_hashes: set[str] = set()
    offset = 0
    for att in attachments:
        try:
            pdf_bytes = read_pdf(att.pdf_s3_key)
        except Exception as exc:  # noqa: BLE001 — a missing PDF skips, re-stage catches up
            if log:
                log.warning("pdf read failed for %s (%s): %s", att.pdf_s3_key, head.report_id, exc)
            continue

        try:
            pages = extract_pages(pdf_bytes)
        except Exception as exc:  # noqa: BLE001 — a corrupt PDF must not sink the report
            if log:
                log.warning("pdf parse failed for %s (%s): %s", att.pdf_s3_key, head.report_id, exc)
            continue  # a bad attachment contributes nothing; its siblings still route

        for p in pages:
            all_pages.append({"page_num": p["page_num"] + offset, "text": p["text"]})

        if crop_pdf is not None:
            try:
                refs, _ = crop_pdf(pdf_bytes, offset, seen_hashes)
                all_images.extend(refs)
            except Exception as exc:  # noqa: BLE001 — figures never block the text KB
                if log:
                    log.warning("figure crop failed for %s (%s): %s", att.pdf_s3_key, head.report_id, exc)

        offset += len(pages)

    if not all_pages:
        if log:
            log.warning("no extractable text for report %s — nothing to route", head.report_id)
        return []

    chunks = chunker(all_pages, chunk_tokens=chunk_tokens, overlap_tokens=overlap_tokens)
    segments = segments_for(chunks, classify=classify, llm=llm, images=all_images)
    # The report's full page text (``[page N]``-marked), carried on every segment
    # so the context branch drives the reused enrich + datapoint extraction over
    # the whole report without re-reading the PDF. Country rides along for the
    # datapoint crisis-brief + storage scope (the gx poll is global, no partition).
    doc_text = "\n\n".join(f"[page {p['page_num']}]\n{p['text']}" for p in all_pages)
    country_iso3 = getattr(head, "country_iso3", None)
    publisher_name = getattr(head, "publisher_name", None)
    publisher_homepage = getattr(head, "publisher_homepage", None)
    return [
        IntakeRecord.from_segment(
            seg,
            source=head.source,
            external_id=head.report_id,
            segment_index=i,
            published_at=head.published_at,
            url=head.source_url,
            title=head.title,
            doc_text=doc_text,
            country_iso3=country_iso3,
            publisher_name=publisher_name,
            publisher_homepage=publisher_homepage,
        )
        for i, seg in enumerate(segments)
    ]


def absorb_documents(
    documents: Sequence["KbRawDocument"],
    **kwargs,
) -> list[IntakeRecord]:
    """Group a flat list of staged documents by ``report_id`` (first-seen order,
    attachments in order) and absorb each report. The top-level entry point a
    source's silver stage calls on a fetch/poll's output."""
    groups: dict[str, list[KbRawDocument]] = {}
    order: list[str] = []
    for doc in documents:
        if doc.report_id not in groups:
            groups[doc.report_id] = []
            order.append(doc.report_id)
        groups[doc.report_id].append(doc)

    records: list[IntakeRecord] = []
    for report_id in order:
        records.extend(absorb_report(groups[report_id], **kwargs))
    return records
