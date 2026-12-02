"""``ReliefWebGXSource`` — ReliefWeb reports as a gx ROUTER_SOURCE (C-1661).

Unlike the signal sources, a ReliefWeb record is a **document**, so this adapter
fans out like ``InsoGXSource`` rather than mapping one record to one signal:

  * ``extract`` runs the source-neutral document absorber
    (:func:`clear_pipeline.providers.document_absorber.absorb_report`) — parse →
    chunk → classify each chunk — once, and stores the segments (a rerun never
    re-parses the PDF or re-calls the chunk classifier).
  * ``to_silver_inputs`` turns the stored segments into one pre-routed
    ``CreateSignalInput`` per section (occurrence/analysis), each carrying its
    chunks + images (``reliefweb.build_segment_signal_inputs``).

It reuses the proven per-country ``ReliefWebConnector.fetch`` (the PDFs are staged
to S3 by fetch; the absorber reads them back in ``extract`` with its own S3
client, since ``extract`` gets only the parsed record).

**Wired (C-1661 activation).** Registered in ``GX_SOURCES`` with ``"reliefweb"``
in ``ROUTER_SOURCES``. The factory now carries the document envelope as a separate
``envelope`` column through ``_silver`` → ``_classify`` → ``_route`` → ``_context``
(``IntakeRecord.apply_envelope``), kept OFF the gold/iceberg write (``_match``
selects explicit columns, so the extra column never reaches ``_gold``/``_push``).
This source defines **no** ``poll_interval_minutes``, so the factory builds **no
poll sensor** — the assets exist but nothing auto-runs on deploy; the SHADOW/active
rollout is governed by the global ``router_context_active`` / ``router_gate_active``
flags (infra-managed per environment), and the first run is the dev-run validation
(materialize ``reliefweb_bronze … _context`` for one country by hand).

Figures run end-to-end behind ``KB_CAPTURE_FIGURES``: ``extract`` crops the
figure regions and stores them to S3 (the envelope then carries the image refs);
the context branch transcribes + upserts ``report_figures`` (``figure_capture``).
Gated off (the default), ``extract`` skips cropping and segments carry no images.

V0 simplifications (flagged): a fixed lookback window stands in for a persisted
poll watermark (idempotent — dedup on report_id / externalId); per-document
location resolution is deferred (``country_ids`` is empty on a segment record —
the gx poll is global, no country partition); in-process PDF text extraction (no
spawn-isolated worker yet).
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from clear_pipeline.providers.kb_sources import reliefweb

# Figure crops for the gx (global-poll) path. Country-independent on purpose: the
# weekly path keys under `reliefweb/kb/figures/<iso3>/<format>`, but the gx poll
# has no iso3 partition. Content-addressed within `<report_id>/`.
_FIGURES_PREFIX = "reliefweb/gx/figures"


@dataclass
class ReliefWebGXSource:
    id_prefix: str = reliefweb.ID_PREFIX
    raw_format: tuple[str, str] = ("json", "application/json")
    lookback_days: int = 7
    # Weekly document poll — a cron schedule (not a poll sensor). Tuesday 07:00 UTC,
    # an hour after the legacy ``reliefweb_fetch_schedule`` (06:00) so the two don't
    # collide during the parallel validation cycle. Built STOPPED by the factory;
    # the operator enables it for the dev run, then the cutover.
    schedule_cron: str = "0 7 * * TUE"
    # ReliefWeb is an AGGREGATOR, not a source: a signal's data_sources attribution
    # is the report's PUBLISHER (OCHA/WFP/…), resolved per report, not a single
    # "reliefweb" row. So this source needs no fixed data_sources row — the
    # deploy-time check (`checks/data_sources`) skips it.
    requires_data_source_row: bool = False
    # ReliefWeb anchors at the report's COUNTRY (the poll is per-country), not a
    # district — like Darfur24. So the geo check skips its district-resolution
    # expectation (a structurally-null districtKey is expected, not a failure).
    resolves_district: bool = False

    @property
    def source(self) -> str:
        return reliefweb.SOURCE

    @property
    def extraction_version(self) -> str:
        """The ``_extract`` cache revision. Folds in the figure-capture setting so
        toggling ``KB_CAPTURE_FIGURES`` BUSTS the cache: ``_extract`` reuses a
        stored extraction keyed by this revision, so without the suffix a report
        first extracted with figures OFF (empty ``images``) would reuse that
        imageless blob forever — the newly-wired cropper would never run for it.
        With the suffix, enabling figures is a new revision → the report is
        re-extracted and its crops produced."""
        from clear_pipeline.defs.knowledgebase.figure_capture import figures_enabled

        base = reliefweb.EXTRACTION_VERSION
        return f"{base}+fig" if figures_enabled() else base

    def poll(self, since: datetime | None) -> list[Any]:
        """One record per report (its PDF attachments grouped), polled across every
        configured country via the existing per-country connector. ``since`` is the
        window start; V0 falls back to a fixed lookback."""
        from clear_pipeline.defs.reliefweb_partitions import list_pipeline_iso3s
        from clear_pipeline.providers.kb_sources.reliefweb import ReliefWebConnector

        end = datetime.now(UTC)
        start = since or (end - timedelta(days=self.lookback_days))
        connector = ReliefWebConnector()
        by_report: dict[str, list] = {}
        for iso3 in list_pipeline_iso3s():
            for doc in connector.fetch(
                country_iso3=iso3, window_start=start.isoformat(), window_end=end.isoformat(),
            ):
                by_report.setdefault(doc.report_id, []).append(doc)
        return [
            {"report_id": rid, "published_at": docs[0].published_at, "docs": [asdict(d) for d in docs]}
            for rid, docs in by_report.items()
        ]

    def external_id(self, record: Any) -> str:
        """Report-level id for the bronze blob; the per-segment Signal ids are
        minted at silver from ``to_silver_inputs``."""
        return f"{reliefweb.ID_PREFIX}{record['report_id']}"

    def published_at(self, record: Any) -> str:
        return record["published_at"]

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record).encode("utf-8")

    def parse(self, raw: bytes) -> Any:
        return json.loads(raw)

    def api_source_id(self) -> str:
        # No fixed source id: ReliefWeb attributes per report to the publisher (see
        # `to_silver_inputs`). The factory passes this to `to_silver_inputs`, which
        # ignores it, so "" is a harmless placeholder — and it must NOT resolve a
        # "reliefweb" row, which does not (and should not) exist.
        return ""

    def last_synced(self) -> datetime | None:
        return None  # V0: fixed lookback window (re-fetch is idempotent via dedup)

    def set_watermark(self, ts: datetime) -> None:
        pass  # V0: no persisted watermark yet

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        raise NotImplementedError("ReliefWeb fans out: the factory calls to_silver_inputs")

    def extract(self, record: Any) -> dict:
        """Absorb the report's PDFs into routed sections, stored for silver. Reads
        the staged PDFs from S3 with its own client (``extract`` gets only the
        parsed record).

        Binds the figure-crop seam: when ``KB_CAPTURE_FIGURES`` is set, each
        segment's page-overlapping figure regions are cropped, stored to S3, and
        carried as ``images`` on the envelope — which the context branch then
        transcribes (``figure_capture``). Gated on the SAME flag as transcription:
        cropping renders graphics-dense pages (memory-heavy), and when
        transcription is off nothing consumes the crops, so paying the render cost
        would be waste — off, segments carry an empty ``images`` list (unchanged)."""
        from clear_pipeline.defs.knowledgebase._pdf_extract import extract_pages
        from clear_pipeline.defs.knowledgebase.figure_capture import figures_enabled
        from clear_pipeline.providers.document import crop_pdf_bytes
        from clear_pipeline.providers.document_absorber import absorb_report
        from clear_pipeline.providers.kb_sources.base import KbRawDocument
        from clear_pipeline.providers.s3 import s3_client

        s3 = s3_client()
        bucket = os.environ["S3_BUCKET"]
        docs = [KbRawDocument(**d) for d in record["docs"]]

        def read_pdf(key: str) -> bytes:
            return s3.get_object(Bucket=bucket, Key=key)["Body"].read()

        crop_pdf = None
        if figures_enabled():
            report_id = str(record["report_id"])

            def _store(png_bytes: bytes, page: int, content_hash: str) -> str:
                # `<prefix>/<report_id>/<page>-<hash>.png` — content-addressed, so a
                # re-extract of the same crop overwrites itself. Country-independent:
                # the gx poll is global (no iso3 partition), unlike the weekly path.
                key = f"{_FIGURES_PREFIX}/{report_id}/{page:04d}-{content_hash}.png"
                s3.put_object(Bucket=bucket, Key=key, Body=png_bytes, ContentType="image/png")
                return key

            def crop_pdf(pdf_bytes: bytes, offset: int, seen_hashes: set[str]):
                return crop_pdf_bytes(
                    pdf_bytes, store=_store, page_offset=offset, seen_hashes=seen_hashes,
                )

        records = absorb_report(
            docs, read_pdf=read_pdf, extract_pages=extract_pages, crop_pdf=crop_pdf,
        )
        return {"segments": reliefweb.serialize_segments(records)}

    def to_silver_inputs(self, record: Any, source_id: str, extraction: dict) -> list[dict]:
        # A ReliefWeb signal's source is the report's PUBLISHER, resolved per report
        # (create-on-miss, so each org keeps its reliability grade) — the same
        # resolveDataSource contract the KB/figures path uses. The factory's
        # `source_id` is unused (see api_source_id). The report's country (the poll
        # is per-country) resolves to a location id so every segment carries a
        # location anchor — the silver check blocks a location-less signal, and a
        # document has no lat/lng at silver.
        from clear_pipeline.providers.clear_api import (
            resolve_country_location_id_by_iso3,
            resolve_data_source,
        )

        head = (record.get("docs") or [{}])[0]
        publisher_source_id = resolve_data_source(
            name=head.get("publisher_name"), homepage=head.get("publisher_homepage"),
        )
        iso3 = head.get("country_iso3")
        country_location_id = resolve_country_location_id_by_iso3(iso3) if iso3 else None
        return reliefweb.build_segment_signal_inputs(
            record["report_id"], extraction["segments"], publisher_source_id,
            country_location_id=country_location_id,
        )

    def mark_seen(self, external_id: str) -> None:
        pass  # No seen-set: gold dedups on externalId.
