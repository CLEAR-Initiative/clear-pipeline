"""Unit tests for the context-branch ingest helper (C-1445 slice 4).

These cover `ingest_intake_records` in isolation — the mapping from an
`IntakeRecord` to a knowledgebase chunk, the skip rules, embedding batching,
and per-record failure isolation — with a fake embedder and a patched
clear-api upsert, so no network, LLM, or embedding client is touched. The
gx `_context` asset wiring (shadow/active, both-fan-out, per-source) is
tested in test_gx_pipeline.py.
"""

import logging
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from clear_pipeline.defs.knowledgebase import datapoints_aggregate as agg_mod
from clear_pipeline.defs.knowledgebase import router_context
from clear_pipeline.defs.knowledgebase import upsert as upsert_mod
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

    assert summary == {"records_ingested": 1, "chunks_inserted": 1, "skipped": 0, "failed": 0, "figures_captured": 0, "figures_merged": 0, "datapoints_extracted": 0, "countries_aggregated": 0, "budget_spent_usd": 0.0, "budget_cap_usd": 0.0, "budget_stopped": False, "stored_ids": ["e1"]}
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
    assert summary["stored_ids"] == []
    assert calls == []


def test_skips_record_without_published_at():
    patcher, calls = _capture_upsert()
    with patcher:
        summary = ingest_intake_records(
            [_record(published_at=None)], embedder=_FakeEmbedder(), log=_LOG,
        )
    assert summary["records_ingested"] == 0
    assert summary["skipped"] == 1
    assert summary["stored_ids"] == []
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
    assert summary["stored_ids"] == ["good"]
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
    assert summary == {"records_ingested": 0, "chunks_inserted": 0, "skipped": 0, "failed": 0, "figures_captured": 0, "figures_merged": 0, "datapoints_extracted": 0, "countries_aggregated": 0, "budget_spent_usd": 0.0, "budget_cap_usd": 0.0, "budget_stopped": False, "stored_ids": []}
    assert calls == []


# ── Document segments (C-1661 slice 5) ───────────────────────────────────────
def _chunk(i, text, p0, p1):
    return {"chunk_index": i, "page_start": p0, "page_end": p1, "text": text}


def _segment_record(report_id, seg_index, chunks, *, occ=True, ana=False, **ov):
    # The factory reconstructs a document record with external_id = the prefixed,
    # PER-SEGMENT Signal id (`reliefweb:<report_id>#s<i>`); the KB key strips the
    # `#s<i>` suffix back to report level.
    base = dict(
        external_id=f"reliefweb:{report_id}#s{seg_index}", source="reliefweb",
        published_at="2026-11-01", title="Sudan sitrep",
        lead="\n\n".join(c["text"] for c in chunks),
        url="https://reliefweb.int/report/x", chunks=chunks, segment_index=seg_index,
        occurrence=occ, analysis=ana,
    )
    base.update(ov)
    return IntakeRecord(**base)


def test_document_segment_uses_its_carried_chunks_not_a_reparse():
    patcher, calls = _capture_upsert()
    chunks = [_chunk(0, "para a", 1, 1), _chunk(1, "para b", 2, 2)]
    with patcher:
        summary = ingest_intake_records([_segment_record("rw-1", 0, chunks)],
                                        embedder=_FakeEmbedder(), log=_LOG)
    assert summary == {"records_ingested": 1, "chunks_inserted": 2, "skipped": 0, "failed": 0, "figures_captured": 0, "figures_merged": 0, "datapoints_extracted": 0, "countries_aggregated": 0, "budget_spent_usd": 0.0, "budget_cap_usd": 0.0, "budget_stopped": False, "stored_ids": ["reliefweb:rw-1#s0"]}
    (kw,) = calls
    assert kw["report_id"] == "rw-1"
    # The carried chunks are used verbatim — NOT re-chunked from title+lead.
    assert [c["chunkText"] for c in kw["chunks"]] == ["para a", "para b"]
    assert [(c["pageStart"], c["pageEnd"]) for c in kw["chunks"]] == [(1, 1), (2, 2)]
    assert [c["chunkIndex"] for c in kw["chunks"]] == [0, 1]


def test_a_reports_segments_are_upserted_together_with_contiguous_indices():
    patcher, calls = _capture_upsert()
    seg0 = _segment_record("rw-1", 0, [_chunk(0, "a", 1, 1), _chunk(1, "b", 2, 2)], occ=True, ana=False)
    seg1 = _segment_record("rw-1", 1, [_chunk(0, "c", 3, 3)], occ=False, ana=True)
    with patcher:
        summary = ingest_intake_records([seg0, seg1], embedder=_FakeEmbedder(), log=_LOG)
    # One report → ONE upsert (not one-per-segment, which would overwrite).
    assert len(calls) == 1
    kw = calls[0]
    assert kw["report_id"] == "rw-1"
    assert [c["chunkText"] for c in kw["chunks"]] == ["a", "b", "c"]
    assert [c["chunkIndex"] for c in kw["chunks"]] == [0, 1, 2]  # renumbered across segments
    assert [c["pageStart"] for c in kw["chunks"]] == [1, 2, 3]
    assert summary == {"records_ingested": 2, "chunks_inserted": 3, "skipped": 0, "failed": 0, "figures_captured": 0, "figures_merged": 0, "datapoints_extracted": 0, "countries_aggregated": 0, "budget_spent_usd": 0.0, "budget_cap_usd": 0.0, "budget_stopped": False, "stored_ids": ["reliefweb:rw-1#s0", "reliefweb:rw-1#s1"]}


def test_both_segment_shapes_key_the_bare_native_report_id():
    # Both the factory shape (external_id `reliefweb:rw-5#s0`) and the absorber /
    # from_segment shape (bare `rw-5`) must key the SAME report-level KB id — the
    # bare native id `rw-5`, which matches the weekly path's existing rows so the
    # routed upsert REPLACES them (C-1661 cutover; reverses #268's source-qualified
    # key now that we align to the weekly path).
    for ext_id in ("rw-5", "reliefweb:rw-5#s0"):
        patcher, calls = _capture_upsert()
        rec = IntakeRecord(
            external_id=ext_id, source="reliefweb", published_at="2026-11-01", title="t",
            lead="x", chunks=[_chunk(0, "x", 1, 1)], segment_index=0, occurrence=True, analysis=False,
        )
        with patcher:
            ingest_intake_records([rec], embedder=_FakeEmbedder(), log=_LOG)
        assert calls[0]["report_id"] == "rw-5"


def test_signals_and_document_reports_upsert_separately():
    patcher, calls = _capture_upsert()
    signal = _record()  # sudan_witness:e1, unique
    seg0 = _segment_record("rw-9", 0, [_chunk(0, "x", 1, 1)])
    seg1 = _segment_record("rw-9", 1, [_chunk(0, "y", 2, 2)], occ=False, ana=True)
    with patcher:
        ingest_intake_records([signal, seg0, seg1], embedder=_FakeEmbedder(), log=_LOG)
    report_ids = sorted(c["report_id"] for c in calls)
    assert report_ids == ["rw-9", "sudan_witness:e1"]  # reliefweb bare id, signal source-qualified


# ── figure capture (back-half) wiring ─────────────────────────────────────────
def _img(page, h):
    from clear_pipeline.providers.document import ImageRef

    return ImageRef(page=page, s3_key=f"s3://figs/{page}/{h}.png", content_hash=h,
                    kind_hint="chart", is_full_page=False, bbox=(0.0, 0.0, 1.0, 1.0))


def test_figures_not_captured_when_gate_off(monkeypatch):
    # Default: KB_CAPTURE_FIGURES off → images are carried but never transcribed,
    # the LLM/vision deps are never built, figures_captured is 0.
    monkeypatch.setattr(router_context.figure_capture, "figures_enabled", lambda: False)
    built = []
    monkeypatch.setattr(router_context.figure_capture, "build_figure_deps",
                        lambda log: built.append(1))
    patcher, _ = _capture_upsert()
    seg = _segment_record("rw-1", 0, [_chunk(0, "body", 1, 1)], ana=True, images=[_img(1, "a")])
    with patcher:
        summary = ingest_intake_records([seg], embedder=_FakeEmbedder(), log=_LOG)
    assert summary["figures_captured"] == 0
    assert built == []  # deps never built on the off path


def test_figures_captured_per_report_when_gate_on(monkeypatch):
    monkeypatch.setattr(router_context.figure_capture, "figures_enabled", lambda: True)
    monkeypatch.setattr(router_context.figure_capture, "build_figure_deps", lambda log: "DEPS")
    seen = []

    def fake_capture(*, report_id, report_title, source_url, images, deps, log):
        seen.append((report_id, [i.content_hash for i in images], deps))
        return len(images), []  # (written, rows): no rows → no inline KB merge

    monkeypatch.setattr(router_context.figure_capture, "capture_report_figures", fake_capture)
    patcher, _ = _capture_upsert()
    # Two segments of one report, each carrying a distinct figure.
    seg0 = _segment_record("rw-1", 0, [_chunk(0, "a", 1, 1)], ana=True, images=[_img(1, "h0")])
    seg1 = _segment_record("rw-1", 1, [_chunk(0, "b", 2, 2)], ana=True, images=[_img(2, "h1")])
    with patcher:
        summary = ingest_intake_records([seg0, seg1], embedder=_FakeEmbedder(), log=_LOG)
    # One capture call for the report, images collected across both segments.
    assert len(seen) == 1
    report_id, hashes, deps = seen[0]
    assert report_id == "rw-1" and hashes == ["h0", "h1"] and deps == "DEPS"
    assert summary["figures_captured"] == 2
    assert summary["figures_merged"] == 0  # no rows returned → merge skipped


def test_no_capture_call_when_report_has_no_images(monkeypatch):
    monkeypatch.setattr(router_context.figure_capture, "figures_enabled", lambda: True)
    monkeypatch.setattr(router_context.figure_capture, "build_figure_deps", lambda log: "DEPS")
    called = []
    monkeypatch.setattr(router_context.figure_capture, "capture_report_figures",
                        lambda **kw: called.append(kw) or (0, []))
    patcher, _ = _capture_upsert()
    seg = _segment_record("rw-1", 0, [_chunk(0, "a", 1, 1)], ana=True)  # no images
    with patcher:
        summary = ingest_intake_records([seg], embedder=_FakeEmbedder(), log=_LOG)
    assert called == [] and summary["figures_captured"] == 0


# ── datapoint extraction wiring (C-1661 cutover) ──────────────────────────────
def test_datapoints_run_for_a_document_report(monkeypatch):
    monkeypatch.setattr(router_context.document_enrich, "build_enrich_deps", lambda log, budget=None: None)
    monkeypatch.setattr(router_context.document_datapoints, "datapoints_enabled", lambda: True)
    monkeypatch.setattr(router_context.document_datapoints, "build_datapoint_deps", lambda log: "DP")
    seen = []

    def fake_extract(rec, *, report_id, deps, log):
        seen.append((report_id, rec.doc_text, deps))
        return {"report_id": report_id, "reporting_period_end": "2026-10-31"}

    monkeypatch.setattr(router_context.document_datapoints, "extract_report_datapoints", fake_extract)
    # Stub the aggregation back-half so this test stays on extraction (its own test
    # below covers the per-country aggregation).
    monkeypatch.setattr(agg_mod, "refresh_country_datapoint_aggregation", lambda *a, **k: {})
    patcher, _ = _capture_upsert()
    seg = _segment_record("rw-1", 0, [_chunk(0, "body", 1, 1)], ana=True,
                          doc_text="[page 1]\nbody text", country_iso3="sdn")
    with patcher:
        summary = ingest_intake_records([seg], embedder=_FakeEmbedder(), log=_LOG)
    assert summary["datapoints_extracted"] == 1
    assert seen == [("rw-1", "[page 1]\nbody text", "DP")]  # bare report_id, carried text


def test_no_datapoint_stack_for_a_signal_only_batch(monkeypatch):
    # sudan_witness signals carry no doc_text — the datapoint deps (LLM provider)
    # must never be built for a signal-only batch.
    monkeypatch.setattr(router_context.document_datapoints, "datapoints_enabled", lambda: True)
    built = []
    monkeypatch.setattr(router_context.document_datapoints, "build_datapoint_deps",
                        lambda log: built.append(1))
    patcher, _ = _capture_upsert()
    with patcher:
        summary = ingest_intake_records([_record()], embedder=_FakeEmbedder(), log=_LOG)
    assert built == [] and summary["datapoints_extracted"] == 0


def test_datapoints_skipped_when_disabled(monkeypatch):
    monkeypatch.setattr(router_context.document_enrich, "build_enrich_deps", lambda log, budget=None: None)
    monkeypatch.setattr(router_context.document_datapoints, "datapoints_enabled", lambda: False)
    built = []
    monkeypatch.setattr(router_context.document_datapoints, "build_datapoint_deps",
                        lambda log: built.append(1))
    patcher, _ = _capture_upsert()
    seg = _segment_record("rw-1", 0, [_chunk(0, "b", 1, 1)], ana=True, doc_text="[page 1]\nb")
    with patcher:
        summary = ingest_intake_records([seg], embedder=_FakeEmbedder(), log=_LOG)
    assert built == [] and summary["datapoints_extracted"] == 0


# ── parallel per-report enrichment (C-1967) ──────────────────────────────────

_DUMMY_DEPS = router_context.document_enrich.EnrichDeps(
    run_context=None, run_extraction=lambda e: None, resolve_location=lambda r: None,
)
_REAL_LOG = logging.getLogger("test-enrich-reports")  # a real Logger (the _enrich_reports annotation)


def _prep(rid, is_doc):
    # A document report (doc_text set → enriched) or a routed signal (no doc_text →
    # passed through). Built with explicit IntakeRecord kwargs so the type checker
    # sees concrete field types.
    rec = IntakeRecord(external_id=rid, source="reliefweb", published_at="2026-01-01",
                       doc_text="[page 1]\nbody text" if is_doc else None)
    return (rec, rid, [{"chunk_index": 0, "text": f"{rid}-body"}])


def _fake_enrich(doc_text, chunks, *, report_id, deps, log):
    return [{**c, "enriched": report_id} for c in chunks]


def test_enrich_reports_parallel_preserves_order_and_skips_signals(monkeypatch):
    monkeypatch.setattr(router_context.document_enrich, "enrich_chunks", _fake_enrich)
    prepared = [_prep("a", True), _prep("sig", False), _prep("b", True)]
    out = router_context._enrich_reports(prepared, deps=_DUMMY_DEPS, workers=4, log=_REAL_LOG)
    assert [rid for _, rid, _ in out] == ["a", "sig", "b"]            # order preserved
    assert out[0][2][0]["enriched"] == "a" and out[2][2][0]["enriched"] == "b"
    assert out[1] is prepared[1]                                     # signal passthrough, untouched


def test_enrich_reports_isolates_a_failing_report(monkeypatch):
    def fake(doc_text, chunks, *, report_id, deps, log):
        if report_id == "bad":
            raise RuntimeError("enrich blew up")
        return [{**c, "enriched": report_id} for c in chunks]

    monkeypatch.setattr(router_context.document_enrich, "enrich_chunks", fake)
    prepared = [_prep("bad", True), _prep("ok", True)]
    out = router_context._enrich_reports(prepared, deps=_DUMMY_DEPS, workers=4, log=_REAL_LOG)
    assert out[0] is prepared[0]                     # failed report falls back to light (unchanged)
    assert out[1][2][0]["enriched"] == "ok"          # the other still enriched


def test_enrich_reports_sequential_path_matches(monkeypatch):
    monkeypatch.setattr(router_context.document_enrich, "enrich_chunks", _fake_enrich)
    prepared = [_prep("a", True), _prep("b", True)]
    out = router_context._enrich_reports(prepared, deps=_DUMMY_DEPS, workers=1, log=_REAL_LOG)
    assert out[0][2][0]["enriched"] == "a" and out[1][2][0]["enriched"] == "b"


# ── aggregation back-half (C-1661 cutover) ────────────────────────────────────
def _doc_seg(report_id, iso3):
    return _segment_record(
        report_id, 0, [_chunk(0, "body", 1, 1)], ana=True,
        doc_text="[page 1]\nbody", country_iso3=iso3,
    )


def _patch_extract_returns_summary(monkeypatch, period_end="2026-10-31"):
    monkeypatch.setattr(router_context.document_enrich, "build_enrich_deps", lambda log, budget=None: None)
    monkeypatch.setattr(router_context.document_datapoints, "datapoints_enabled", lambda: True)
    monkeypatch.setattr(router_context.document_datapoints, "build_datapoint_deps", lambda log: "DP")
    monkeypatch.setattr(
        router_context.document_datapoints, "extract_report_datapoints",
        lambda rec, *, report_id, deps, log: {
            "report_id": report_id, "reporting_period_end": period_end,
        },
    )


def test_aggregation_runs_once_per_country(monkeypatch):
    _patch_extract_returns_summary(monkeypatch)
    calls = []
    monkeypatch.setattr(agg_mod, "refresh_country_datapoint_aggregation",
                        lambda iso3, batch, log: calls.append((iso3, batch)) or {})
    patcher, _ = _capture_upsert()
    # Two reports in sdn, one in tcd → aggregation fires once per country.
    batch = [_doc_seg("rw-1", "sdn"), _doc_seg("rw-2", "sdn"), _doc_seg("rw-3", "tcd")]
    with patcher:
        summary = ingest_intake_records(batch, embedder=_FakeEmbedder(), log=_LOG)
    assert summary["countries_aggregated"] == 2
    by_country = {iso3: b for iso3, b in calls}
    assert set(by_country) == {"sdn", "tcd"}
    assert len(by_country["sdn"]) == 2 and len(by_country["tcd"]) == 1
    # The grouped summaries carry reporting_period_end for the rollup's retro window.
    assert by_country["sdn"][0]["reporting_period_end"] == "2026-10-31"


def test_aggregation_excludes_reports_without_country(monkeypatch):
    _patch_extract_returns_summary(monkeypatch)
    calls = []
    monkeypatch.setattr(agg_mod, "refresh_country_datapoint_aggregation",
                        lambda iso3, batch, log: calls.append(iso3) or {})
    patcher, _ = _capture_upsert()
    # A report whose country didn't resolve: extracted, but NOT keyed to a partition.
    with patcher:
        summary = ingest_intake_records([_doc_seg("rw-1", None)], embedder=_FakeEmbedder(), log=_LOG)
    assert summary["datapoints_extracted"] == 1           # still extracted
    assert calls == [] and summary["countries_aggregated"] == 0  # never defaulted a country


def test_aggregation_failure_is_isolated(monkeypatch):
    _patch_extract_returns_summary(monkeypatch)

    def _boom(iso3, batch, log):
        raise RuntimeError("clear-api down")

    monkeypatch.setattr(agg_mod, "refresh_country_datapoint_aggregation", _boom)
    patcher, calls = _capture_upsert()
    with patcher:
        summary = ingest_intake_records([_doc_seg("rw-1", "sdn")], embedder=_FakeEmbedder(), log=_LOG)
    # The batch is not aborted: the report was still ingested, just not aggregated.
    assert summary["records_ingested"] == 1 and summary["countries_aggregated"] == 0
    assert len(calls) == 1  # KB upsert still happened


def test_reused_report_still_triggers_aggregation(monkeypatch):
    # C-1661 P1 regression: on a rerun every report comes back reused, so extraction
    # returns the marker, not a fresh summary. It must still key the country into the
    # aggregation so the rollup recomputes from the stored rows — else a refresh that
    # failed once leaves totals stale after the weekly trigger retires.
    monkeypatch.setattr(router_context.document_enrich, "build_enrich_deps", lambda log, budget=None: None)
    monkeypatch.setattr(router_context.document_datapoints, "datapoints_enabled", lambda: True)
    monkeypatch.setattr(router_context.document_datapoints, "build_datapoint_deps", lambda log: "DP")
    monkeypatch.setattr(
        router_context.document_datapoints, "extract_report_datapoints",
        lambda rec, *, report_id, deps, log: {"reused": True},
    )
    calls = []
    monkeypatch.setattr(agg_mod, "refresh_country_datapoint_aggregation",
                        lambda iso3, batch, log: calls.append((iso3, batch)) or {})
    patcher, _ = _capture_upsert()
    with patcher:
        summary = ingest_intake_records([_doc_seg("rw-1", "sdn")], embedder=_FakeEmbedder(), log=_LOG)
    # The country is refreshed even though nothing was freshly extracted this run...
    assert summary["countries_aggregated"] == 1
    assert len(calls) == 1 and calls[0][0] == "sdn"
    # ...the reused marker makes the batch non-empty (so the refresh runs) but carries
    # no reporting_period_end to widen the window.
    assert calls[0][1] == [{"reused": True}]
    # A reused report is not a fresh write, so it is NOT counted as extracted.
    assert summary["datapoints_extracted"] == 0


# ── figure→KB inline merge (C-1661 cutover) ───────────────────────────────────
def test_figures_merged_into_kb_after_capture(monkeypatch):
    monkeypatch.setattr(router_context.figure_capture, "figures_enabled", lambda: True)
    monkeypatch.setattr(router_context.figure_capture, "build_figure_deps", lambda log: "DEPS")
    fig_row = {
        "pageNumber": 1, "bbox": [], "isFullPage": False, "s3Key": "s3://f/1.png",
        "kind": "chart", "title": "T", "description": "D", "transcription": {"kind": "chart"},
        "sourceId": None, "locationIds": ["loc-1"], "locationPcodes": [],
        "eventTypes": ["flood"], "needSectors": ["wash"],
        "timeRangeStart": "2024-01-01", "timeRangeEnd": "2024-02-01",
    }
    monkeypatch.setattr(router_context.figure_capture, "capture_report_figures",
                        lambda **kw: (1, [fig_row]))
    merged = []
    # Patch at the source module: router_context lazily imports the merge helper from upsert.
    monkeypatch.setattr(upsert_mod, "merge_report_figures_to_kb",
                        lambda **kw: merged.append(kw) or 3)
    emb = _FakeEmbedder()
    patcher, calls = _capture_upsert()
    seg = _segment_record("rw-1", 0, [_chunk(0, "a", 1, 1)], ana=True, images=[_img(1, "h0")])
    with patcher:
        summary = ingest_intake_records([seg], embedder=emb, log=_LOG)
    assert summary["figures_merged"] == 3
    assert len(merged) == 1
    mc = merged[0]
    assert mc["report_id"] == "rw-1"
    # Normalized to the merge shape (snake_case) via the shared _normalize_figure_input.
    assert mc["figures"][0]["s3_key"] == "s3://f/1.png" and mc["figures"][0]["page"] == 1
    # Same embedder as the report's text chunks, and the same provenance key the text upsert used.
    assert mc["embedder"] is emb
    assert mc["report_s3_key"] == calls[0]["s3_key"]


def test_figure_merge_failure_is_isolated(monkeypatch):
    monkeypatch.setattr(router_context.figure_capture, "figures_enabled", lambda: True)
    monkeypatch.setattr(router_context.figure_capture, "build_figure_deps", lambda log: "DEPS")
    fig_row = {
        "pageNumber": 1, "bbox": [], "isFullPage": False, "s3Key": "s3://f/1.png",
        "kind": "chart", "title": None, "transcription": None,
        "locationIds": [], "locationPcodes": [], "eventTypes": [], "needSectors": [],
        "timeRangeStart": None, "timeRangeEnd": None,
    }
    monkeypatch.setattr(router_context.figure_capture, "capture_report_figures",
                        lambda **kw: (1, [fig_row]))

    def _boom(**kw):
        raise RuntimeError("clear-api down")

    monkeypatch.setattr(upsert_mod, "merge_report_figures_to_kb", _boom)
    patcher, calls = _capture_upsert()
    seg = _segment_record("rw-1", 0, [_chunk(0, "a", 1, 1)], ana=True, images=[_img(1, "h0")])
    with patcher:
        summary = ingest_intake_records([seg], embedder=_FakeEmbedder(), log=_LOG)
    # Capture counted, merge failed but isolated — the report still ingested.
    assert summary["figures_captured"] == 1 and summary["figures_merged"] == 0
    assert summary["records_ingested"] == 1 and len(calls) == 1


# ── enrich wiring (C-1661 cutover) ────────────────────────────────────────────
def test_enrich_flows_context_and_params_into_the_kb_row(monkeypatch):
    import types

    from clear_pipeline.defs.knowledgebase.document_enrich import EnrichDeps

    params = types.SimpleNamespace(
        locations=[types.SimpleNamespace(pcode="SD01")], time_range_start="2024-01-01",
        time_range_end="2024-02-01", event_types=["flood"], need_sectors=["wash"],
    )
    fake_deps = EnrichDeps(
        run_context=lambda doc, chunk, cache_key: "CTX",
        run_extraction=lambda embedded: params,
        resolve_location=lambda ref: "loc-1" if ref.pcode == "SD01" else None,
    )
    monkeypatch.setattr(router_context.document_enrich, "build_enrich_deps", lambda log, budget=None: fake_deps)
    monkeypatch.setattr(router_context.document_datapoints, "datapoints_enabled", lambda: False)

    # A recording embedder so we can assert WHAT got embedded (the contextualized text).
    embedded_inputs: list[str] = []

    class _RecEmbedder(_FakeEmbedder):
        def embed(self, texts, *, input_type="document"):
            embedded_inputs.extend(texts)
            return super().embed(texts, input_type=input_type)

    patcher, calls = _capture_upsert()
    seg = _segment_record("rw-1", 0, [_chunk(0, "flooding in gezira", 1, 1)], ana=True,
                          doc_text="[page 1]\nflooding in gezira", country_ids=["SD"])
    with patcher:
        ingest_intake_records([seg], embedder=_RecEmbedder(), log=_LOG)
    (row,) = calls[0]["chunks"]
    assert row["contextPrefix"] == "CTX"
    assert row["embeddedText"] == "CTX\n\nflooding in gezira"
    assert row["eventTypes"] == ["flood"] and row["needSectors"] == ["wash"]
    assert row["locationIds"] == ["loc-1", "SD"]  # extracted id + country anchor kept
    assert row["timeRangeStart"] == "2024-01-01"
    assert embedded_inputs == ["CTX\n\nflooding in gezira"]  # the contextualized text was embedded


def test_cap_report_chunks_truncates_across_a_reports_segments():
    from clear_pipeline.defs.knowledgebase.router_context import _cap_report_chunks

    def ch(n):
        return [_chunk(i, f"c{i}", 1, 1) for i in range(n)]

    # One report, two segments (3 + 2 chunks), limit 4 → keep 3 then 1 (report-level).
    capped = _cap_report_chunks([(_record(), "rw-1", ch(3)), (_record(), "rw-1", ch(2))], 4, _LOG)
    assert [len(c) for _, _, c in capped] == [3, 1]
    # A different report resets the budget.
    capped2 = _cap_report_chunks([(_record(), "rw-9", ch(5))], 4, _LOG)
    assert [len(c) for _, _, c in capped2] == [4]


def test_enrich_reports_skips_when_the_run_budget_is_spent(monkeypatch):
    from clear_pipeline.providers.guardrails import RunBudget

    calls = []

    def fake(doc_text, chunks, *, report_id, deps, log):
        calls.append(report_id)
        return [{**c, "enriched": report_id} for c in chunks]

    monkeypatch.setattr(router_context.document_enrich, "enrich_chunks", fake)
    prepared = [_prep("a", True), _prep("b", True)]
    out = router_context._enrich_reports(
        prepared, deps=_DUMMY_DEPS, workers=1, log=_REAL_LOG, budget=RunBudget(0.0),
    )
    assert calls == []
    assert out[0] is prepared[0] and out[1] is prepared[1]


def test_enrich_reports_enriches_while_the_budget_allows(monkeypatch):
    from clear_pipeline.providers.guardrails import RunBudget

    monkeypatch.setattr(router_context.document_enrich, "enrich_chunks", _fake_enrich)
    prepared = [_prep("a", True), _prep("b", True)]
    out = router_context._enrich_reports(
        prepared, deps=_DUMMY_DEPS, workers=1, log=_REAL_LOG, budget=RunBudget(5.0),
    )
    assert out[0][2][0]["enriched"] == "a" and out[1][2][0]["enriched"] == "b"
