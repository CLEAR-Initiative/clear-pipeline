"""Figure-capture **back-half** for router-routed document segments (C-1661).

Cropping moved *upstream* into the absorber (``providers.document.crop_figures``):
by the time a document segment reaches the context branch it already carries its
figure crops as :class:`~clear_pipeline.providers.document.ImageRef`\\ s — each a
``page`` + a stored-PNG ``s3_key`` + ``bbox`` + ``content_hash``. This module is
the *downstream* half the legacy weekly ``kb_figures`` asset also performed, minus
the cropping it no longer owns: **fetch** each already-stored crop, **transcribe**
it with the vision model, **enrich** it with the same retrieval tags text chunks
get, and **upsert** the report's figures to clear-api's ``report_figures``
(replace-on-reingest). It works on an *image*, never a PDF, which is exactly why
it lives here on the consuming branch rather than in the absorber.

It runs **only** when ``KB_CAPTURE_FIGURES`` is set — the same gate, the same
``report_figures`` write, and (crucially) the **same source-qualified
``report_id``** the context branch keys its KB chunks on
(``router_context._report_id`` → ``reliefweb:rw-1``, *not* the legacy weekly
path's bare numeric id). Keying figures and chunks identically is what lets the
context path merge a report's figures into the KB **inline** right after capture
(``router_context`` → ``merge_report_figures_to_kb``) and keeps them joinable to
its text. (The ``report_figures_pending_kb_merge`` queue + the
``reliefweb_weekly_figure_kb_sync`` asset remain only as the backfill / manual
recovery drain for a report whose inline merge raised — C-1661 retired the weekly
sync as the live path.)

Everything a real run needs — the S3 fetch, the vision call, the enrichment LLM,
the source/location resolvers, the clear-api upsert — is bundled in
:class:`FigureDeps` and injected, so the orchestration (dedupe by content hash,
the per-report cap, the never-wipe-on-empty rule, per-figure error isolation) is
unit-tested without S3, pdfplumber, an LLM or clear-api. :func:`build_figure_deps`
constructs the real bundle; tests pass fakes.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Callable

if TYPE_CHECKING:
    from logging import Logger

    from clear_pipeline.defs.knowledgebase.enrich import ExtractedParameters, LocationRef
    from clear_pipeline.providers.document import ImageRef
    from clear_pipeline.providers.vision import FigureTranscription

# Same opt-in gate as the weekly ``kb_figures`` asset: rendering is gone (cropping
# moved upstream), but vision transcription is still the costly part, so capture
# stays off until deliberately enabled.
_CAPTURE_FIGURES = os.environ.get("KB_CAPTURE_FIGURES", "0").strip().lower() in ("1", "true", "yes")
# Runaway guard — a report whose absorber flagged every page shouldn't fan out
# into hundreds of vision calls. Head-N per report (mirrors kb_figures).
_MAX_FIGURES_PER_REPORT = int(os.environ.get("KB_MAX_FIGURES_PER_REPORT", "40"))
# The model that did the transcription — recorded on every figure row for
# provenance (mirrors kb_figures / report_datapoints.extractedByModel).
_VISION_MODEL_TAG = os.environ.get("LLM_VISION_MODEL", os.environ.get("LLM_EXTRACTION_MODEL", "haiku"))


def figures_enabled() -> bool:
    """True when ``KB_CAPTURE_FIGURES`` is set — the context branch only builds
    the (LLM-bearing) figure deps and runs capture when this is on."""
    return _CAPTURE_FIGURES


@dataclass(frozen=True)
class FigureDeps:
    """The injected I/O a figure capture needs. :func:`build_figure_deps` wires the
    real ones; a test constructs this with fakes. Built **once** per ingest (not
    per report) so the vision/enrichment providers are reused across the batch."""

    fetch_png: Callable[[str], bytes]
    transcribe: Callable[..., "FigureTranscription | None"]
    # transcription → retrieval params (locations / time / event types / sectors).
    enrich: Callable[["FigureTranscription"], "ExtractedParameters"]
    # transcription → a resolved ``data_sources`` id for the figure's attribution.
    resolve_source: Callable[["FigureTranscription"], str | None]
    # one extracted LocationRef → a CLEAR location id (or None if unresolvable).
    resolve_location: Callable[["LocationRef"], str | None]
    # (report_id, report_title, source_url, extracted_by_model, figures) → result.
    upsert: Callable[..., dict]
    model_tag: str = _VISION_MODEL_TAG
    max_figures: int = _MAX_FIGURES_PER_REPORT


def _kind_from_hint(kind_hint: str | None) -> str:
    """Fallback figure ``kind`` when vision transcription is unavailable: map the
    absorber's structural hint to a stored kind. 'table' → table; anything else
    ('image'/'page') → infographic (mirrors ``kb_figures.fig_kind_from_hint``)."""
    return "table" if kind_hint == "table" else "infographic"


def _figure_input(
    image: "ImageRef",
    *,
    kind: str,
    transcription: "FigureTranscription | None",
    params: "ExtractedParameters",
    source_id: str | None,
    location_ids: list[str],
    location_pcodes: list[str],
) -> dict:
    """One ``ReportFigureInput`` row — the same shape ``kb_figures`` builds, but
    from an already-cropped :class:`ImageRef` (crop + S3 upload happened upstream
    in the absorber) rather than from a freshly-rendered page."""
    return {
        "pageNumber": image.page,
        "bbox": list(image.bbox) if image.bbox is not None else [],
        "isFullPage": image.is_full_page,
        "s3Key": image.s3_key,
        "kind": kind,
        "title": transcription.title if transcription else None,
        "description": transcription.description if transcription else None,
        "transcription": transcription.model_dump() if transcription else None,
        "sourceId": source_id,
        "locationIds": location_ids,
        "locationPcodes": location_pcodes,
        "eventTypes": params.event_types,
        "needSectors": list(params.need_sectors),
        "timeRangeStart": params.time_range_start,
        "timeRangeEnd": params.time_range_end,
    }


def _dedupe_by_hash(images: list["ImageRef"]) -> list["ImageRef"]:
    """Collapse a report's images to one per ``content_hash``, first-seen order.

    A figure on a page two segments share is attached to *both* segments
    (``document.attach_images`` — overlapping chunk page-ranges), so collecting a
    report's images across its segments yields duplicates; the figure store wants
    each crop once."""
    seen: set[str] = set()
    out: list[ImageRef] = []
    for img in images:
        if img.content_hash in seen:
            continue
        seen.add(img.content_hash)
        out.append(img)
    return out


def capture_report_figures(
    *,
    report_id: str,
    report_title: str,
    source_url: str,
    images: list["ImageRef"],
    deps: FigureDeps,
    log: "Logger",
) -> "tuple[int, list[dict]]":
    """Transcribe + enrich + upsert one report's figure crops; return
    ``(written, rows)`` — the count written and the ``ReportFigureInput`` rows that
    landed (``(0, [])`` when none). The caller uses ``rows`` to merge the figures
    into the KB inline (``merge_report_figures_to_kb``, via ``_normalize_figure_input``).

    ``images`` are this report's crops across all its segments (deduped here by
    content hash). Each is fetched from S3, transcribed (best-effort: a vision or
    fetch failure drops *that* figure, never the report), enriched, and collected
    into one ``upsertReportFigures`` call under ``report_id`` — which MUST be the
    same source-qualified key the context branch upserts the report's KB chunks
    under, so the two stay joinable.

    **Never upserts an empty list** (#142-B): ``upsertReportFigures`` deletes-then-
    inserts per report, so sending ``[]`` would wipe a report's previously-captured
    figures, and a transcription/fetch failure that captures nothing looks
    identical to a genuinely figure-less report. A figure that rendered but whose
    *transcription* failed is still kept (its ``kind`` falls back to the structural
    hint); only a wholly-empty capture skips the upsert."""
    rows: list[dict] = []
    for image in _dedupe_by_hash(images):
        if len(rows) >= deps.max_figures:
            break
        try:
            png = deps.fetch_png(image.s3_key)
        except Exception as exc:  # noqa: BLE001 — a missing crop drops one figure
            log.warning("[figures] fetch failed for %s (%s): %s", image.s3_key, report_id, exc)
            continue

        try:
            transcription = deps.transcribe(
                png_bytes=png, kind_hint=image.kind_hint, page_context=None,
            )
        except Exception as exc:  # noqa: BLE001 — transcription is best-effort
            log.warning("[figures] transcription failed for %s (%s): %s", image.s3_key, report_id, exc)
            transcription = None

        kind = (transcription.kind if transcription else None) or _kind_from_hint(image.kind_hint)
        params, source_id = _enrich_one(transcription, deps, report_id, image, log)
        location_ids, location_pcodes = _resolve_locations(params, deps, log)
        rows.append(_figure_input(
            image, kind=kind, transcription=transcription, params=params,
            source_id=source_id, location_ids=location_ids, location_pcodes=location_pcodes,
        ))

    if not rows:
        log.info("[figures] report %s captured no figures — skipping upsert (not wiping)", report_id)
        return 0, []

    try:
        result = deps.upsert(
            report_id=report_id,
            report_title=report_title,
            source_url=source_url,
            extracted_by_model=deps.model_tag,
            figures=rows,
        )
    except Exception as exc:  # noqa: BLE001 — one bad report, not the batch
        log.warning("[figures] upsert_report_figures failed for %s — skipping: %s", report_id, exc)
        return 0, []
    written = int(result.get("count", len(rows)))
    log.info("[figures] captured %d figure(s) for report %s", written, report_id)
    return written, rows


def _enrich_one(
    transcription: "FigureTranscription | None",
    deps: FigureDeps,
    report_id: str,
    image: "ImageRef",
    log: "Logger",
) -> "tuple[ExtractedParameters, str | None]":
    """Retrieval params + resolved source id for one figure. No transcription (the
    vision call failed) → empty params and no source (the crop is still stored).
    Both halves are best-effort: an enrichment or resolver hiccup degrades to
    empty rather than dropping the figure."""
    from clear_pipeline.defs.knowledgebase.enrich import ExtractedParameters

    if transcription is None:
        return ExtractedParameters(), None
    params = ExtractedParameters()
    try:
        params = deps.enrich(transcription)
    except Exception as exc:  # noqa: BLE001 — enrichment is best-effort
        log.warning("[figures] enrich failed for %s p%s: %s", report_id, image.page, exc)
    source_id = None
    try:
        source_id = deps.resolve_source(transcription)
    except Exception as exc:  # noqa: BLE001 — attribution is best-effort
        log.warning("[figures] source resolve failed for %s p%s: %s", report_id, image.page, exc)
    return params, source_id


def _resolve_locations(
    params: "ExtractedParameters", deps: FigureDeps, log: "Logger",
) -> "tuple[list[str], list[str]]":
    """Split a figure's extracted locations into resolved CLEAR ids and leftover
    unresolved pcodes (mirrors ``kb_figures``). A resolver failure on one ref
    drops only that ref."""
    resolved_ids: list[str] = []
    unresolved_pcodes: list[str] = []
    for ref in params.locations:
        try:
            loc_id = deps.resolve_location(ref)
        except Exception as exc:  # noqa: BLE001 — one bad ref, not the figure
            log.warning("[figures] location resolve failed: %s", exc)
            loc_id = None
        if loc_id:
            resolved_ids.append(loc_id)
        elif ref.pcode:
            unresolved_pcodes.append(ref.pcode)
    return resolved_ids, unresolved_pcodes


def build_figure_deps(log: "Logger") -> FigureDeps:
    """Wire the real capture I/O: S3 crop fetch, the vision transcriber, the
    ``extraction`` enrichment LLM, source/location resolvers, and the clear-api
    figures upsert. Heavy imports stay inside so merely importing the context
    module (the shadow path) never pulls the vision/S3/extraction stack."""
    from clear_pipeline.defs.knowledgebase.enrich import (
        EXTRACTION_SYSTEM,
        ExtractedParameters,
        _resolve_location,
    )
    from clear_pipeline.providers import clear_api, make_llm_provider
    from clear_pipeline.providers.vision import flatten_transcription, transcribe_figure

    bucket = os.environ["S3_BUCKET"]

    def fetch_png(s3_key: str) -> bytes:
        from clear_pipeline.providers.s3 import s3_client

        obj = s3_client().get_object(Bucket=bucket, Key=s3_key)
        return obj["Body"].read()

    llm_extract = make_llm_provider("extraction")

    def enrich(t: "FigureTranscription") -> "ExtractedParameters":
        blob = flatten_transcription(t)
        if not blob:
            return ExtractedParameters()
        return llm_extract.complete_structured(
            system=EXTRACTION_SYSTEM,
            user=f"Figure transcription:\n\n{blob}",
            schema=ExtractedParameters,
            max_tokens=1200,
        )

    def resolve_source(t: "FigureTranscription") -> str | None:
        # A routed document segment carries no publisher metadata, so the only
        # attribution available is what the vision pass read off the figure itself.
        name = (t.source or "").strip()
        if not name:
            return None
        try:
            return clear_api.resolve_data_source(name=name)
        except Exception:  # noqa: BLE001 — attribution is best-effort
            return None

    return FigureDeps(
        fetch_png=fetch_png,
        transcribe=transcribe_figure,
        enrich=enrich,
        resolve_source=resolve_source,
        resolve_location=_resolve_location,
        upsert=clear_api.upsert_report_figures,
    )
