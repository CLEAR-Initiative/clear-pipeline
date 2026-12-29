"""Source-neutral **document** primitives — the pre-router front-end shared by
every document source (ReliefWeb, manual uploads, and whatever comes next).

A document source's absorber normalizes a PDF (or any paged document) into one
**content envelope** the ingestion router and both downstream branches consume
without knowing where it came from:

  pages ─► chunk_pages ─► chunks ──┐
  pdf    ─► crop_figures ─► image refs ─┤─► segments_for ─► Segments
                                   └─ label each chunk occ/analysis, group
                                      like-labelled runs, attach page-overlapping
                                      images → one Segment per router fork

Everything here is deliberately free of source-specific terminology (no
``report_*``) and of pipeline I/O: ``chunk_pages`` is pure; ``crop_figures`` takes
its storage and its renderer injected, so the orchestration is unit-testable and
the same function serves ReliefWeb's polled absorber and manual's staged push.
The expensive *vision transcription* of a crop is **not** here — that works on an
image, not a PDF, so it lives on the consuming (context) branch, gated; this
module only ever produces image **refs**.

The chunker is the long-standing ``_slice_into_chunks`` (re-exported from
``defs/knowledgebase/chunks`` for back-compat); the sectioniser is the former
``report_sections``. Chunk labelling reuses the router's own occurrence/analysis
contract (:func:`clear_pipeline.providers.router.classify_text`) so a chunk's
judgement matches the item-level router.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from clear_pipeline.providers.pdf_regions import detect_figure_regions, pad_bbox
from clear_pipeline.providers.pdf_render import image_hash, render_region_png
from clear_pipeline.providers.router import RoutingDecision, classify_text

if TYPE_CHECKING:
    from logging import Logger

    from clear_pipeline.providers.llm import LLMProvider

# A chunk as the chunker emits it: {chunk_index, page_start, page_end, text}.
Chunk = dict
# Labels one chunk's text occurrence/analysis. Injected in tests; the default
# wraps ``router.classify_text``.
ChunkClassifier = Callable[[str], RoutingDecision]

# Lazily-loaded tiktoken encoding — deliberately NOT loaded at import.
# ``get_encoding`` downloads the BPE vocab over the network on a cold cache, and
# this module is imported broadly; loading at import would turn a cold cache or
# blocked egress into a hang at import for every consumer. Load on first use;
# it's then amortised across the process.
_ENCODING: Any = None


def _encoding() -> Any:
    global _ENCODING
    if _ENCODING is None:
        import tiktoken

        _ENCODING = tiktoken.get_encoding("cl100k_base")
    return _ENCODING


# ── Text → chunks ─────────────────────────────────────────────────────────────
def chunk_pages(
    pages: list[dict], *, chunk_tokens: int, overlap_tokens: int,
) -> list[Chunk]:
    """Concatenate pages, encode once, window over token IDs.

    The alternative — chunking per-page — leaves short pages under-represented and
    long pages sliced arbitrarily. Whole-doc windowing is simpler and produces
    uniformly-sized chunks; the per-token page map lets us still recover the
    source pages a chunk spans. Each chunk is ``{chunk_index, page_start,
    page_end, text}``.

    (Moved verbatim from ``knowledgebase.chunks._slice_into_chunks`` — the
    canonical home is now this source-neutral module; ``chunks`` re-exports it.)
    """
    enc = _encoding()
    token_ids: list[int] = []
    token_to_page: list[int] = []
    for page in pages:
        page_tokens = enc.encode(page["text"])
        token_ids.extend(page_tokens)
        token_to_page.extend([page["page_num"]] * len(page_tokens))
        # Separator tokens; count against the page they follow so they don't
        # distort chunk boundaries.
        sep_tokens = enc.encode("\n\n")
        token_ids.extend(sep_tokens)
        token_to_page.extend([page["page_num"]] * len(sep_tokens))

    if not token_ids:
        return []

    chunks: list[Chunk] = []
    step = chunk_tokens - overlap_tokens
    if step <= 0:
        raise ValueError(
            f"Overlap {overlap_tokens} must be less than chunk size {chunk_tokens}",
        )

    for start in range(0, len(token_ids), step):
        end = min(start + chunk_tokens, len(token_ids))
        window = token_ids[start:end]
        if not window:
            break
        text = enc.decode(window).strip()
        if not text:
            continue
        chunks.append({
            "chunk_index": len(chunks),
            "page_start": token_to_page[start],
            "page_end": token_to_page[end - 1],
            "text": text,
        })
        if end == len(token_ids):
            break

    return chunks


# ── PDF → figure crops (image refs) ───────────────────────────────────────────
@dataclass(frozen=True)
class ImageRef:
    """A cropped figure region, stored and pointed at by the envelope. The crop's
    bytes live wherever ``store`` put them (``s3_key``); downstream transcription
    fetches them by that key. ``page`` is 1-based and aligned with the chunker's
    page numbering so a figure can be attached to the segment(s) covering its
    page. ``bbox`` is ``None`` for a whole-page composite."""

    page: int
    s3_key: str
    content_hash: str
    kind_hint: str
    is_full_page: bool
    bbox: tuple[float, float, float, float] | None = None


# store(png_bytes, page, content_hash) -> durable key for the crop.
FigureStore = Callable[[bytes, int, str], str]
# True if a page carries renderable content — used to advance the page offset so
# figure page numbers line up with the chunker's (which drops blank pages). The
# caller passes the SAME rule its text extractor uses.
PageNonEmpty = Callable[[Any], bool]


def _default_nonempty(page: Any) -> bool:
    try:
        return bool((page.extract_text() or "").strip())
    except Exception:  # noqa: BLE001 — a page we cannot read counts as empty
        return False


def crop_figures(
    pdf_pages: Iterable[Any],
    *,
    store: FigureStore,
    page_offset: int = 0,
    seen_hashes: set[str] | None = None,
    limit: int | None = None,
    detect: Callable[[Any], list] = detect_figure_regions,
    render: Callable[..., bytes] = render_region_png,
    hash_png: Callable[[bytes], str] = image_hash,
    page_nonempty: PageNonEmpty = _default_nonempty,
    log: "Logger | None" = None,
) -> tuple[list[ImageRef], int]:
    """Detect, crop and store every figure region across ``pdf_pages``; return
    ``(image_refs, n_nonempty_pages)``.

    The cheap half of figure capture (detection is free, a stored PNG is small):
    no vision transcription — that is a downstream, gated consumer's job, and this
    produces only refs. ``store``, ``detect``, ``render`` and ``hash_png`` are
    injected so the orchestration (dedupe by content hash across pages, the
    per-document ``limit``, page-offset bookkeeping) is unit-testable without a
    real PDF or S3. ``n_nonempty_pages`` is what a multi-PDF caller advances
    ``page_offset`` by between PDFs so page numbers stay aligned with the chunker.
    Best-effort per page/region: one bad page or region contributes nothing rather
    than aborting the document."""
    seen = seen_hashes if seen_hashes is not None else set()
    refs: list[ImageRef] = []
    n_nonempty = 0

    for i, page in enumerate(pdf_pages):
        page_num = i + 1 + page_offset
        if page_nonempty(page):
            n_nonempty += 1

        # Keep iterating (to finish the page count) even once the cap is hit.
        if limit is not None and len(refs) >= limit:
            continue
        try:
            regions = detect(page)
        except Exception as exc:  # noqa: BLE001 — isolate detection failures
            if log:
                log.warning("figure detect failed on page %d: %s", page_num, exc)
            continue

        for region in regions or []:
            if limit is not None and len(refs) >= limit:
                break
            try:
                bbox = region.bbox
                if not region.is_full_page:
                    bbox = pad_bbox(bbox, float(page.width), float(page.height))
                png = render(page, bbox, is_full_page=region.is_full_page)
                h = hash_png(png)
                if h in seen:
                    continue  # repeated banner/logo across pages
                seen.add(h)
                s3_key = store(png, page_num, h)
                refs.append(ImageRef(
                    page=page_num,
                    s3_key=s3_key,
                    content_hash=h,
                    kind_hint=region.kind_hint,
                    is_full_page=region.is_full_page,
                    bbox=None if region.is_full_page else tuple(bbox),
                ))
            except Exception as exc:  # noqa: BLE001 — isolate per-region
                if log:
                    log.warning(
                        "figure crop failed on page %d (%s): %s",
                        page_num, getattr(region, "kind_hint", "?"), exc,
                    )
    return refs, n_nonempty


def closing_pages(pdf_pages: Iterable[Any]) -> Iterator[Any]:
    for page in pdf_pages:
        try:
            yield page
        finally:
            page.close()


def crop_pdf_bytes(
    pdf_bytes: bytes,
    *,
    store: FigureStore,
    page_offset: int = 0,
    seen_hashes: set[str] | None = None,
    limit: int | None = None,
    log: "Logger | None" = None,
) -> tuple[list[ImageRef], int]:
    """Open a PDF's bytes and crop its figures (:func:`crop_figures`). The thin
    I/O adapter the absorber calls per attachment; pdfplumber is imported lazily
    so merely importing this module stays cheap for the chunk-only consumers."""
    import io

    import pdfplumber

    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        return crop_figures(
            closing_pages(pdf.pages), store=store, page_offset=page_offset,
            seen_hashes=seen_hashes, limit=limit, log=log,
        )


# ── Chunks (+ images) → Segments ──────────────────────────────────────────────
@dataclass(frozen=True)
class Segment:
    """A run of consecutive document chunks sharing one occurrence/analysis label
    — the unit the router fans a document out into (one IntakeRecord per segment).
    ``images`` are the figure crops whose page falls within the segment's page
    range (attached by :func:`attach_images`)."""

    occurrence: bool
    analysis: bool
    chunks: tuple[Chunk, ...]
    images: tuple[ImageRef, ...] = field(default_factory=tuple)

    @property
    def text(self) -> str:
        """The segment's text: its chunks joined in document order."""
        return "\n\n".join(c["text"] for c in self.chunks)

    @property
    def page_start(self) -> int:
        return self.chunks[0]["page_start"]

    @property
    def page_end(self) -> int:
        return self.chunks[-1]["page_end"]

    @property
    def routes_to_event(self) -> bool:
        return self.occurrence

    @property
    def routes_to_context(self) -> bool:
        return self.analysis

    @property
    def routes_nowhere(self) -> bool:
        """Neither label: the segment reaches no branch, so it is dropped before
        fan-out (``segments_for(drop_nowhere=True)``)."""
        return not self.occurrence and not self.analysis


def sectionize(labelled_chunks: Iterable[tuple[Chunk, RoutingDecision]]) -> list[Segment]:
    """Merge consecutive chunks that share an (occurrence, analysis) label into
    segments, preserving document order; a label change starts a new segment.

    Pure and deterministic — no LLM. ``neither``-labelled runs become segments too
    (``routes_nowhere``) so page coverage stays inspectable; the caller drops them
    before fan-out. Non-adjacent runs of the same label stay separate segments —
    the document's own order is kept."""
    segments: list[Segment] = []
    run: list[Chunk] = []
    label: tuple[bool, bool] | None = None
    for chunk, decision in labelled_chunks:
        key = (decision.occurrence, decision.analysis)
        if label is None or key == label:
            run.append(chunk)
        else:
            segments.append(Segment(label[0], label[1], tuple(run)))
            run = [chunk]
        label = key
    if run and label is not None:
        segments.append(Segment(label[0], label[1], tuple(run)))
    return segments


def attach_images(segments: Sequence[Segment], image_refs: Iterable[ImageRef]) -> list[Segment]:
    """Attach each image to every segment whose page range covers the image's
    page. A figure on a page shared by two segments (chunks overlap by design)
    attaches to both — downstream dedupes by ``content_hash``, so no branch loses
    a figure. Returns new Segments; the inputs are unchanged."""
    refs = list(image_refs)
    out: list[Segment] = []
    for seg in segments:
        imgs = tuple(r for r in refs if seg.page_start <= r.page <= seg.page_end)
        out.append(Segment(seg.occurrence, seg.analysis, seg.chunks, imgs) if imgs else seg)
    return out


def label_chunks(
    chunks: Sequence[Chunk],
    *,
    classify: ChunkClassifier | None = None,
    llm: "LLMProvider | None" = None,
) -> list[tuple[Chunk, RoutingDecision]]:
    """Label each chunk occurrence/analysis, in order. ``classify`` is injected in
    tests; the default calls :func:`router.classify_text` (one LLM call per chunk
    — a shared ``llm`` provider is threaded through so a batch reuses one client)."""
    # Build ONE provider for the whole report when labelling with the default
    # classifier: otherwise ``classify_text(llm=None)`` would make a fresh provider
    # per chunk, rebuilding the client and resetting the fallback provider's
    # circuit breaker between chunks (so repeated primary failures never trip it).
    if classify is None and llm is None:
        from clear_pipeline.providers.llm import make_llm_provider

        llm = make_llm_provider("signal")
    cls = classify or (lambda text: classify_text(text, llm=llm))
    return [(chunk, cls(chunk["text"])) for chunk in chunks]


def segments_for(
    chunks: Sequence[Chunk],
    *,
    classify: ChunkClassifier | None = None,
    llm: "LLMProvider | None" = None,
    images: Iterable[ImageRef] | None = None,
    drop_nowhere: bool = True,
) -> list[Segment]:
    """Label ``chunks``, group them into segments, and attach any ``images`` by
    page overlap. By default drops ``neither`` segments — they route to no branch
    — so the result is exactly the segments to fan out. Images on a dropped page
    fall away with it (nothing routes them)."""
    segments = sectionize(label_chunks(chunks, classify=classify, llm=llm))
    if images is not None:
        segments = attach_images(segments, images)
    if drop_nowhere:
        return [s for s in segments if not s.routes_nowhere]
    return segments
