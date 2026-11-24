"""Unit tests for the context-branch ingest helper (C-1445 slice 4).

These cover `ingest_intake_records` in isolation — the mapping from an
`IntakeRecord` to a knowledgebase chunk, the skip rules, embedding batching,
and per-record failure isolation — with a fake embedder and a patched
clear-api upsert, so no network, LLM, or embedding client is touched. The
gx `_context` asset wiring (shadow/active, both-fan-out, per-source) is
tested in test_gx_pipeline.py.
"""

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from clear_pipeline.defs.knowledgebase import router_context
from clear_pipeline.defs.knowledgebase.router_context import ingest_intake_records
from clear_pipeline.providers import clear_api, nominatim
from clear_pipeline.providers.intake_record import IntakeRecord

_LOG = SimpleNamespace(warning=lambda *a, **k: None, info=lambda *a, **k: None)


class _FakeEmbedder:
    """Counts embed() calls so batching can be asserted; returns one vector per text."""

    provider_name = "fake-provider"
    model = "fake-model"

    def __init__(self):
        self.calls = 0

    def embed(self, texts, *, input_type="document"):
        self.calls += 1
        return [SimpleNamespace(embedding=[0.1, 0.2, 0.3]) for _ in texts]


def _record(**overrides) -> IntakeRecord:
    base = dict(
        external_id="e1",
        source="sudan_witness",
        published_at="2026-01-01",
        title="Flooding in Gezira",
        lead="Heavy rains displaced thousands across the state.",
        url="https://example.org/post/1",
        location_id="loc-9",
        country_ids=["SD"],
        start_date="2026-01-01",
        end_date="2026-01-02",
        event_type="flood",
        signal_input={"rawS3Key": "bronze/sudan_witness/raw-1.json"},
    )
    base.update(overrides)
    return IntakeRecord(**base)


def _capture_upsert():
    """Patch clear_api.upsert_knowledgebase_chunks; return (patcher, calls list)."""
    calls: list[dict] = []

    def fake(**kwargs):
        calls.append(kwargs)
        return {"reportId": kwargs["report_id"], "chunksDeleted": 0,
                "chunksInserted": len(kwargs["chunks"])}

    return patch.object(clear_api, "upsert_knowledgebase_chunks", side_effect=fake), calls


def test_maps_record_fields_into_a_kb_chunk():
    patcher, calls = _capture_upsert()
    emb = _FakeEmbedder()
    with patcher:
        summary = ingest_intake_records([_record()], embedder=emb, log=_LOG)

    assert summary == {"records_ingested": 1, "chunks_inserted": 1, "skipped": 0, "failed": 0}
    assert len(calls) == 1
    kw = calls[0]
    # Report-level: dedup key is <source>:<externalId>; provenance is the bronze key.
    assert kw["report_id"] == "sudan_witness:e1"
    assert kw["report_title"] == "Flooding in Gezira"
    assert kw["source_url"] == "https://example.org/post/1"
    assert kw["s3_key"] == "bronze/sudan_witness/raw-1.json"
    assert kw["published_at"] == "2026-01-01"
    # Chunk-level: text is title + lead; extraction reused from the record, no LLM.
    (chunk,) = kw["chunks"]
    assert chunk["chunkText"] == "Flooding in Gezira\n\nHeavy rains displaced thousands across the state."
    assert chunk["embeddedText"] == chunk["chunkText"]
    assert chunk["contextPrefix"] == ""
    assert chunk["embedding"] == [0.1, 0.2, 0.3]
    assert chunk["embeddingProvider"] == "fake-provider"
    # Resolved location + country anchor (no coords on this record, so no geocode).
    assert chunk["locationIds"] == ["loc-9", "SD"]
    assert chunk["locationPcodes"] == []
    assert chunk["eventTypes"] == ["flood"]
    assert chunk["timeRangeStart"] == "2026-01-01"
    assert chunk["timeRangeEnd"] == "2026-01-02"
    # One batched embed call for the single chunk — never a per-chunk LLM round-trip.
    assert emb.calls == 1


def test_location_falls_back_to_country_ids():
    patcher, calls = _capture_upsert()
    with patcher:
        ingest_intake_records(
            [_record(location_id=None, country_ids=["SD", "TD"])],
            embedder=_FakeEmbedder(), log=_LOG,
        )
    assert calls[0]["chunks"][0]["locationIds"] == ["SD", "TD"]


def test_missing_event_type_yields_empty_event_types():
    patcher, calls = _capture_upsert()
    with patcher:
        ingest_intake_records([_record(event_type=None)], embedder=_FakeEmbedder(), log=_LOG)
    assert calls[0]["chunks"][0]["eventTypes"] == []


def test_skips_record_without_text():
    patcher, calls = _capture_upsert()
    with patcher:
        summary = ingest_intake_records(
            [_record(title=None, lead=None)], embedder=_FakeEmbedder(), log=_LOG,
        )
    assert summary["records_ingested"] == 0
    assert summary["skipped"] == 1
    assert calls == []


def test_skips_record_without_published_at():
    patcher, calls = _capture_upsert()
    with patcher:
        summary = ingest_intake_records(
            [_record(published_at=None)], embedder=_FakeEmbedder(), log=_LOG,
        )
    assert summary["records_ingested"] == 0
    assert summary["skipped"] == 1
    assert calls == []


def test_title_only_record_still_ingests():
    # A routed signal with a title but no lead still has content.
    patcher, calls = _capture_upsert()
    with patcher:
        summary = ingest_intake_records([_record(lead=None)], embedder=_FakeEmbedder(), log=_LOG)
    assert summary["records_ingested"] == 1
    assert calls[0]["chunks"][0]["chunkText"] == "Flooding in Gezira"


def test_per_record_upsert_failure_is_isolated():
    calls: list[dict] = []

    def fake(**kwargs):
        if kwargs["report_id"] == "sudan_witness:bad":
            raise clear_api.ClearApiError("clear-api rejected it")
        calls.append(kwargs)
        return {"reportId": kwargs["report_id"], "chunksDeleted": 0,
                "chunksInserted": len(kwargs["chunks"])}

    records = [_record(external_id="bad"), _record(external_id="good")]
    with patch.object(clear_api, "upsert_knowledgebase_chunks", side_effect=fake):
        summary = ingest_intake_records(records, embedder=_FakeEmbedder(), log=_LOG)

    assert summary["records_ingested"] == 1
    assert summary["failed"] == 1
    assert [c["report_id"] for c in calls] == ["sudan_witness:good"]


def test_embeddings_are_batched_across_records():
    # 130 single-chunk records → two embed batches (128 + 2), not 130 calls.
    patcher, _calls = _capture_upsert()
    emb = _FakeEmbedder()
    records = [_record(external_id=f"e{i}") for i in range(130)]
    with patcher:
        summary = ingest_intake_records(records, embedder=emb, log=_LOG)
    assert summary["records_ingested"] == 130
    assert emb.calls == 2


def test_embedding_count_mismatch_raises():
    class _ShortEmbedder:
        provider_name = "fake"
        model = "fake"

        def embed(self, texts, *, input_type="document"):
            return [SimpleNamespace(embedding=[0.0])]  # one vector regardless of input

    patcher, _calls = _capture_upsert()
    with patcher, pytest.raises(RuntimeError, match="embedding count mismatch"):
        ingest_intake_records(
            [_record(external_id="a"), _record(external_id="b")],
            embedder=_ShortEmbedder(), log=_LOG,
        )


def test_coordinates_resolved_to_admin_locations():
    # A routed signal with only lat/lng: reverse-geocode → A2 (district) + A1 (state).
    patcher, calls = _capture_upsert()
    reverse_ret = {"address": {"county": "Gezira", "state": "Al Jazirah", "country": "Sudan"}}
    resolved = {("Gezira", 2): "loc-a2", ("Al Jazirah", 1): "loc-a1"}
    with patcher, \
         patch.object(nominatim, "reverse", return_value=reverse_ret), \
         patch.object(clear_api, "resolve_location",
                      side_effect=lambda *, name, admin_level: resolved.get((name, admin_level))):
        ingest_intake_records(
            [_record(location_id=None, country_ids=[], lat=14.0, lng=33.4)],
            embedder=_FakeEmbedder(), log=_LOG,
        )
    assert calls[0]["chunks"][0]["locationIds"] == ["loc-a2", "loc-a1"]


def test_coordinate_geocode_disabled_leaves_no_location():
    # Geocoder off (reverse returns None) and no other anchor → empty locationIds.
    patcher, calls = _capture_upsert()
    with patcher, patch.object(nominatim, "reverse", return_value=None):
        ingest_intake_records(
            [_record(location_id=None, country_ids=[], lat=14.0, lng=33.4)],
            embedder=_FakeEmbedder(), log=_LOG,
        )
    assert calls[0]["chunks"][0]["locationIds"] == []


def test_resolved_location_skips_geocode():
    # With a resolved location_id already on the record, no reverse geocode runs.
    patcher, _calls = _capture_upsert()
    with patcher, patch.object(nominatim, "reverse") as mock_reverse:
        ingest_intake_records([_record(lat=14.0, lng=33.4)], embedder=_FakeEmbedder(), log=_LOG)
    mock_reverse.assert_not_called()


def test_transient_upsert_is_retried(monkeypatch):
    monkeypatch.setattr(router_context, "_SLEEP", lambda _s: None)
    attempts = {"n": 0}

    def flaky(**kwargs):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("transient 503")
        return {"reportId": kwargs["report_id"], "chunksDeleted": 0,
                "chunksInserted": len(kwargs["chunks"])}

    with patch.object(clear_api, "upsert_knowledgebase_chunks", side_effect=flaky):
        summary = ingest_intake_records([_record()], embedder=_FakeEmbedder(), log=_LOG)
    assert summary["records_ingested"] == 1
    assert attempts["n"] == 2  # failed once, retried, succeeded


def test_clear_api_error_is_not_retried(monkeypatch):
    monkeypatch.setattr(router_context, "_SLEEP", lambda _s: None)
    attempts = {"n": 0}

    def always_4xx(**_kwargs):
        attempts["n"] += 1
        raise clear_api.ClearApiError("bad payload")

    with patch.object(clear_api, "upsert_knowledgebase_chunks", side_effect=always_4xx):
        summary = ingest_intake_records([_record()], embedder=_FakeEmbedder(), log=_LOG)
    assert summary["failed"] == 1
    assert attempts["n"] == 1  # permanent client error — no retry


def test_empty_input_is_a_noop():
    patcher, calls = _capture_upsert()
    with patcher:
        summary = ingest_intake_records([], embedder=_FakeEmbedder(), log=_LOG)
    assert summary == {"records_ingested": 0, "chunks_inserted": 0, "skipped": 0, "failed": 0}
    assert calls == []
