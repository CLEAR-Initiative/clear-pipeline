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

V0 simplifications (flagged): a fixed lookback window stands in for a persisted
poll watermark (idempotent — dedup on report_id / externalId); figure capture is
implemented on the context branch (``figure_capture`` — transcribe + upsert
``report_figures``), gated off behind ``KB_CAPTURE_FIGURES``; per-document location
resolution is deferred (``country_ids`` is empty on a segment record — the gx poll
is global, no country partition); in-process PDF text extraction (no spawn-isolated
worker yet).
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from clear_pipeline.providers.clear_api import get_source_id_by_name
from clear_pipeline.providers.kb_sources import reliefweb


@dataclass
class ReliefWebGXSource:
    id_prefix: str = reliefweb.ID_PREFIX
    extraction_version: str = reliefweb.EXTRACTION_VERSION
    raw_format: tuple[str, str] = ("json", "application/json")
    lookback_days: int = 7

    @property
    def source(self) -> str:
        return reliefweb.SOURCE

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
        return get_source_id_by_name(reliefweb.SOURCE)

    def last_synced(self) -> datetime | None:
        return None  # V0: fixed lookback window (re-fetch is idempotent via dedup)

    def set_watermark(self, ts: datetime) -> None:
        pass  # V0: no persisted watermark yet

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        raise NotImplementedError("ReliefWeb fans out: the factory calls to_silver_inputs")

    def extract(self, record: Any) -> dict:
        """Absorb the report's PDFs into routed sections, stored for silver. Reads
        the staged PDFs from S3 with its own client (``extract`` gets only the
        parsed record)."""
        from clear_pipeline.defs.knowledgebase._pdf_extract import extract_pages
        from clear_pipeline.providers.document_absorber import absorb_report
        from clear_pipeline.providers.kb_sources.base import KbRawDocument
        from clear_pipeline.providers.s3 import s3_client

        s3 = s3_client()
        bucket = os.environ["S3_BUCKET"]
        docs = [KbRawDocument(**d) for d in record["docs"]]

        def read_pdf(key: str) -> bytes:
            return s3.get_object(Bucket=bucket, Key=key)["Body"].read()

        records = absorb_report(docs, read_pdf=read_pdf, extract_pages=extract_pages)
        return {"segments": reliefweb.serialize_segments(records)}

    def to_silver_inputs(self, record: Any, source_id: str, extraction: dict) -> list[dict]:
        return reliefweb.build_segment_signal_inputs(
            record["report_id"], extraction["segments"], source_id,
        )

    def mark_seen(self, external_id: str) -> None:
        pass  # No seen-set: gold dedups on externalId.
