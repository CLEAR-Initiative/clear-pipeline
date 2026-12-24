from __future__ import annotations

import json
import logging
import os
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar

from clear_pipeline.providers.kb_sources import reliefweb

_FIGURES_PREFIX = "reliefweb/gx/figures"
_log = logging.getLogger(__name__)


@dataclass
class ReliefWebGXSource:
    id_prefix: str = reliefweb.ID_PREFIX
    raw_format: tuple[str, str] = ("json", "application/json")
    lookback_days: int = 7
    schedule_cron: str = "0 7 * * *"
    # 6 h cap, overriding the factory's 60 min gx default: a document poll is heavy
    # (parse → classify → embed → KB write across every report), the work the
    # retiring weekly KB build did under the 6 h instance default.
    max_runtime_seconds: int = 21600
    requires_data_source_row: bool = False
    resolves_district: bool = False
    run_tags: ClassVar[dict[str, str]] = {"clear/weight": "heavy"}

    @property
    def source(self) -> str:
        return reliefweb.SOURCE

    @property
    def extraction_version(self) -> str:
        from clear_pipeline.defs.knowledgebase.figure_capture import figures_enabled

        base = reliefweb.EXTRACTION_VERSION
        return f"{base}+fig" if figures_enabled() else base

    def poll(self, since: datetime | None) -> list[Any]:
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
        return f"{reliefweb.ID_PREFIX}{record['report_id']}"

    def published_at(self, record: Any) -> str:
        return record["published_at"]

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record).encode("utf-8")

    def parse(self, raw: bytes) -> Any:
        return json.loads(raw)

    def api_source_id(self) -> str:
        return ""

    def last_synced(self) -> datetime | None:
        return None

    def set_watermark(self, ts: datetime) -> None:
        pass

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        raise NotImplementedError("ReliefWeb fans out: the factory calls to_silver_inputs")

    def extract(self, record: Any) -> dict:
        from clear_pipeline.defs.knowledgebase._pdf_isolate import extract_pages_resilient
        from clear_pipeline.defs.knowledgebase.figure_capture import (
            figures_enabled,
            figures_per_report_cap,
        )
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
            cap = figures_per_report_cap()
            captured = 0

            def _store(png_bytes: bytes, page: int, content_hash: str) -> str:
                key = f"{_FIGURES_PREFIX}/{report_id}/{page:04d}-{content_hash}.png"
                s3.put_object(Bucket=bucket, Key=key, Body=png_bytes, ContentType="image/png")
                return key

            def crop_pdf(pdf_bytes: bytes, offset: int, seen_hashes: set[str]):
                nonlocal captured
                remaining = cap - captured
                if remaining <= 0:
                    _log.warning(
                        "report %s hit the %d-figure cap — cropping no further attachment",
                        report_id, cap,
                    )
                    return [], 0
                refs, nonempty = crop_pdf_bytes(
                    pdf_bytes, store=_store, page_offset=offset, seen_hashes=seen_hashes,
                    limit=remaining, log=_log,
                )
                captured += len(refs)
                return refs, nonempty

        records = absorb_report(
            docs,
            read_pdf=read_pdf,
            extract_pages=lambda pdf_bytes: extract_pages_resilient(pdf_bytes, log=_log),
            crop_pdf=crop_pdf,
            log=_log,
        )
        return {"segments": reliefweb.serialize_segments(records)}

    def to_silver_inputs(self, record: Any, source_id: str, extraction: dict) -> list[dict]:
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
        pass
