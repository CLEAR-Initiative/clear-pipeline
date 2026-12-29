"""Chunk enrichment for document reports (C-1661): reuses the weekly context +
extraction over carried chunks. Orchestration (context prefix, param resolution,
kill-switch, per-chunk isolation) is exercised with an injected ``EnrichDeps`` —
no LLM."""

import logging
import types

from clear_pipeline.defs.knowledgebase.document_enrich import EnrichDeps, enrich_chunks

log = logging.getLogger("test")


def _chunk(i, text):
    return {"chunk_index": i, "page_start": i, "page_end": i, "text": text}


def _params(locations=(), ts=None, te=None, events=(), sectors=()):
    return types.SimpleNamespace(
        locations=list(locations), time_range_start=ts, time_range_end=te,
        event_types=list(events), need_sectors=list(sectors),
    )


def _loc(pcode=None):
    return types.SimpleNamespace(pcode=pcode)


def _deps(*, context="CTX", extraction=None, resolve=None, read=None, write=None):
    return EnrichDeps(
        run_context=(lambda doc, chunk, cache_key: context) if context is not None else None,
        run_extraction=extraction or (lambda embedded: _params()),
        resolve_location=resolve or (lambda ref: None),
        read_enriched=read,
        write_enriched=write,
    )


def test_enriches_each_chunk_with_prefix_and_params():
    params = _params(locations=[_loc("SD01"), _loc("SD02")], ts="2024-01-01", te="2024-02-01",
                     events=["flood"], sectors=["wash"])
    resolve = {"SD01": "loc-1"}.get
    out = enrich_chunks("DOCTEXT", [_chunk(0, "body")], report_id="rw-1",
                        deps=_deps(extraction=lambda e: params, resolve=lambda r: resolve(r.pcode)),
                        log=log)
    (c,) = out
    assert c["context_prefix"] == "CTX"
    assert c["embedded_text"] == "CTX\n\nbody"      # prefix prepended → what gets embedded
    e = c["enriched"]
    assert e["location_ids"] == ["loc-1"] and e["location_pcodes"] == ["SD02"]
    assert e["event_types"] == ["flood"] and e["need_sectors"] == ["wash"]
    assert e["time_range_start"] == "2024-01-01"


def test_kill_switch_skips_prefix_but_still_extracts():
    # run_context None (KB_SKIP_CONTEXTUALIZATION) → no prefix, embed raw text, but
    # extraction still runs so the chunk is still tagged.
    out = enrich_chunks("DOC", [_chunk(0, "body")], report_id="rw-1",
                        deps=_deps(context=None, extraction=lambda e: _params(events=["flood"])),
                        log=log)
    (c,) = out
    assert c["context_prefix"] == "" and c["embedded_text"] == "body"
    assert c["enriched"]["event_types"] == ["flood"]


def test_the_embedded_text_is_what_extraction_reads():
    seen = {}

    def extraction(embedded):
        seen["in"] = embedded
        return _params()

    enrich_chunks("DOC", [_chunk(0, "body")], report_id="rw-1",
                  deps=_deps(context="CTX", extraction=extraction), log=log)
    assert seen["in"] == "CTX\n\nbody"  # extraction sees the contextualized text


def test_a_failing_chunk_falls_back_to_light():
    def extraction(embedded):
        if "bad" in embedded:
            raise RuntimeError("extraction blew up")
        return _params()

    out = enrich_chunks("DOC", [_chunk(0, "bad"), _chunk(1, "ok")], report_id="rw-1",
                        deps=_deps(extraction=extraction), log=log)
    assert "enriched" not in out[0]      # bad chunk is unenriched (light fallback)
    assert out[1]["enriched"]["event_types"] == []  # the good one still enriched


# ── enriched-chunk reuse cache (C-1967) ──────────────────────────────────────

def test_cache_hit_reuses_and_skips_the_llm():
    cached = [{"chunk_index": 0, "text": "body", "embedded_text": "CTX\n\nbody",
               "enriched": {"event_types": ["flood"]}}]
    calls = {"extraction": 0}

    def extraction(embedded):
        calls["extraction"] += 1
        return _params()

    out = enrich_chunks("DOC", [_chunk(0, "body")], report_id="rw-1",
                        deps=_deps(extraction=extraction, read=lambda cid: cached), log=log)
    assert out is cached               # the cached enrichment is returned verbatim
    assert calls["extraction"] == 0    # no per-chunk LLM work done


def test_cache_miss_enriches_then_writes_under_a_content_key():
    written = {}
    out = enrich_chunks("DOC", [_chunk(0, "body")], report_id="rw-1",
                        deps=_deps(read=lambda cid: None,
                                   write=lambda cid, enriched: written.update(cid=cid, rows=enriched)),
                        log=log)
    assert written["cid"].startswith("rw-1:")   # cache id = report_id + chunk fingerprint
    assert written["rows"] is out and out[0]["enriched"]["event_types"] == []


def test_cache_id_distinguishes_segments_with_the_same_chunk_count():
    # Two segments of one report, each a single chunk — must NOT share a cache id,
    # or one segment's rows overwrite / get returned for the other (Greptile P1).
    from clear_pipeline.defs.knowledgebase.document_enrich import _cache_id

    a = _cache_id("rw-1", [_chunk(0, "segment A text")])
    b = _cache_id("rw-1", [_chunk(0, "segment B text")])
    assert a != b
    assert _cache_id("rw-1", [_chunk(0, "same")]) == _cache_id("rw-1", [_chunk(9, "same")])  # text, not index


def test_degraded_run_is_not_cached():
    # A per-chunk failure (light fallback) must NOT be persisted, so a later
    # healthy run re-enriches instead of reusing the degraded output.
    def extraction(embedded):
        raise RuntimeError("LLM down")

    wrote = {"called": False}
    enrich_chunks("DOC", [_chunk(0, "body")], report_id="rw-1",
                  deps=_deps(extraction=extraction, read=lambda cid: None,
                             write=lambda cid, rows: wrote.update(called=True)),
                  log=log)
    assert wrote["called"] is False


def test_transient_location_failure_keeps_chunk_but_blocks_caching():
    # A transient location lookup failure must not be cached (else the dropped
    # location is locked in on reuse) — but the chunk keeps its context + params.
    from clear_pipeline.defs.knowledgebase.document_enrich import TransientLocationError

    def resolve(ref):
        raise TransientLocationError("clear-api 502")

    wrote = {"called": False}
    out = enrich_chunks("DOC", [_chunk(0, "body")], report_id="rw-1",
                        deps=_deps(extraction=lambda e: _params(locations=[_loc("SD01")], events=["flood"]),
                                   resolve=resolve, read=lambda cid: None,
                                   write=lambda cid, rows: wrote.update(called=True)),
                        log=log)
    assert wrote["called"] is False                       # not cached
    assert out[0]["enriched"]["event_types"] == ["flood"]  # but the chunk is still enriched
    assert out[0]["enriched"]["location_ids"] == []        # the transient-miss location dropped this run


def test_enrich_concurrency_guardrail(monkeypatch):
    from clear_pipeline.providers.guardrails import load_guardrails

    monkeypatch.delenv("KB_ENRICH_CONCURRENCY", raising=False)
    assert load_guardrails().enrich_concurrency == 4          # default
    monkeypatch.setenv("KB_ENRICH_CONCURRENCY", "8")
    assert load_guardrails().enrich_concurrency == 8
    monkeypatch.setenv("KB_ENRICH_CONCURRENCY", "0")
    assert load_guardrails().enrich_concurrency == 1          # floored at 1


def test_over_budget_and_uncached_embeds_light_chunks():
    from clear_pipeline.providers.guardrails import RunBudget

    chunks = [_chunk(0, "body")]
    out = enrich_chunks("DOC", chunks, report_id="rw-1", deps=_deps(), log=log, budget=RunBudget(0.0))
    assert out is chunks
    assert "enriched" not in out[0] and "context_prefix" not in out[0]


def test_cache_is_reused_even_when_over_budget():
    from clear_pipeline.providers.guardrails import RunBudget

    cached = [{"chunk_index": 0, "text": "body", "enriched": {"location_ids": []}}]
    out = enrich_chunks(
        "DOC", [_chunk(0, "body")], report_id="rw-1",
        deps=_deps(read=lambda cid: cached), log=log, budget=RunBudget(0.0),
    )
    assert out is cached
