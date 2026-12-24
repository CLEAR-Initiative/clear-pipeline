from __future__ import annotations

from unittest.mock import MagicMock

import dagster as dg
import pytest

from clear_pipeline.defs.knowledgebase import manual_ingest

CONFIG = manual_ingest.ManualDocumentConfig(
    s3_key="reliefweb/manual-uploads/2026/heavy.pdf",
    report_id="manual:heavy-2026",
    report_title="Heavy sitrep",
    source_url="https://example.org/heavy.pdf",
    published_at="2026-12-01",
)


@pytest.fixture
def _stub_s3(monkeypatch):
    monkeypatch.setenv("S3_BUCKET", "clear-test")
    monkeypatch.setattr(manual_ingest, "load_guardrails", lambda: MagicMock())
    client = MagicMock()
    client.get_object.return_value = {"Body": MagicMock(read=lambda: b"%PDF-1.7")}
    monkeypatch.setattr(manual_ingest, "_s3_client", lambda: client)
    return client


def test_a_manual_upload_parses_through_the_resilient_parser(monkeypatch, _stub_s3):
    seen: list[bytes] = []

    def fake(pdf_bytes, *, log=None):
        seen.append(pdf_bytes)
        return []

    monkeypatch.setattr(manual_ingest, "extract_pages_resilient", fake)

    with pytest.raises(dg.Failure, match="No extractable text"):
        manual_ingest.process_manual_document(dg.build_op_context(), CONFIG)

    assert seen == [b"%PDF-1.7"]


def test_a_manual_upload_fails_only_when_both_parsers_fail(monkeypatch, _stub_s3):
    def fake(pdf_bytes, *, log=None):
        raise RuntimeError("pdfplumber and pypdf are both out")

    monkeypatch.setattr(manual_ingest, "extract_pages_resilient", fake)

    with pytest.raises(dg.Failure, match="pdfplumber and pypdf both failed"):
        manual_ingest.process_manual_document(dg.build_op_context(), CONFIG)
