"""Tests for `_existing_enriched_count` — the enrich asset's skip-if-exists
check that lets a resume reuse a prior run's (expensive) LLM enrichment from
S3 instead of re-paying for it.
"""

from unittest.mock import MagicMock

from clear_pipeline.defs.knowledgebase import enrich as en


def _s3_returning(body: bytes) -> MagicMock:
    s3 = MagicMock()
    obj_body = MagicMock()
    obj_body.read.return_value = body
    s3.get_object.return_value = {"Body": obj_body}
    return s3


def test_counts_enriched_lines():
    s3 = _s3_returning(b'{"chunk_index":0}\n{"chunk_index":1}\n')
    assert en._existing_enriched_count(s3, "bucket", "key") == 2


def test_none_when_not_yet_enriched():
    s3 = MagicMock()
    s3.get_object.side_effect = Exception("NoSuchKey")
    assert en._existing_enriched_count(s3, "bucket", "key") is None


def test_none_when_empty():
    s3 = _s3_returning(b"")
    assert en._existing_enriched_count(s3, "bucket", "key") is None


# ── kb_chunks reuses an existing chunk file (review on PR #285) ─────────────
# `kb_pdf_text` reuses an already-extracted report but still passes it
# downstream, so without this check every run re-chunks the whole staged
# back-catalogue. After a change to CHUNK_TOKENS that would rewrite those files
# with windows that no longer match the enriched rows `kb_upsert` reads — and
# re-chunking an old report means re-paying for an LLM call per chunk, at ~6x
# more chunks, to change evidence that is already indexed and working.
# New settings apply to NEW reports.

from clear_pipeline.defs.knowledgebase import chunks as ch


def test_an_already_chunked_report_reports_its_existing_count():
    s3 = _s3_returning(b'{"chunk_index":0}\n{"chunk_index":1}\n{"chunk_index":2}\n')
    assert ch._existing_chunk_count(s3, "bucket", "key") == 3


def test_a_report_with_no_chunk_file_is_chunked():
    s3 = MagicMock()
    s3.get_object.side_effect = Exception("NoSuchKey")
    assert ch._existing_chunk_count(s3, "bucket", "key") is None


def test_an_empty_chunk_file_is_rechunked_rather_than_trusted():
    s3 = _s3_returning(b"")
    assert ch._existing_chunk_count(s3, "bucket", "key") is None


def test_the_chunk_settings_are_the_new_smaller_window():
    # Pins the PR's actual change, so a later edit to one constant without the
    # other is visible.
    assert (ch.CHUNK_TOKENS, ch.CHUNK_OVERLAP_TOKENS) == (140, 40)
