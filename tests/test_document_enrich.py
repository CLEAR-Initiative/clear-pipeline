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


def _deps(*, context="CTX", extraction=None, resolve=None):
    return EnrichDeps(
        run_context=(lambda doc, chunk, cache_key: context) if context is not None else None,
        run_extraction=extraction or (lambda embedded: _params()),
        resolve_location=resolve or (lambda ref: None),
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
