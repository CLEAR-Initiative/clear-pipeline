"""Datapoint extraction for document reports (C-1661): the context branch drives
the reused weekly extractor over a report's carried ``doc_text``. The orchestration
(kill switch, idempotency skip, no-doc skip, per-report failure isolation) is
exercised with an injected ``DatapointDeps`` — no LLM, no clear-api."""

import logging

from clear_pipeline.defs.knowledgebase import document_datapoints as dp
from clear_pipeline.defs.knowledgebase.document_datapoints import (
    DatapointDeps,
    extract_report_datapoints,
)
from clear_pipeline.providers.intake_record import IntakeRecord

log = logging.getLogger("test")


def _rec(**ov) -> IntakeRecord:
    base = dict(
        external_id="rw-1", source="reliefweb", published_at="2026-11-01",
        title="Sudan sitrep", url="https://reliefweb.int/r", segment_index=0,
        doc_text="[page 1]\nFlooding displaced 1,240 people.", country_iso3="sdn",
    )
    base.update(ov)
    return IntakeRecord(**base)


def _deps(sink, *, already=False, boom=False):
    def extract(**kw):
        if boom:
            raise RuntimeError("all domains failed")
        sink.append(kw)
        # The weekly extractor's summary — carries ``reporting_period_end``, which the
        # context path's aggregation back-half needs for its retrospective window.
        return {"report_id": kw["report_id"], "reporting_period_end": "2026-10-31", "ok": True}

    return DatapointDeps(extract=extract, already_extracted=lambda _rid: already, llm=object())


def test_extracts_for_a_document_report():
    sink: list = []
    summary = extract_report_datapoints(_rec(), report_id="rw-1", deps=_deps(sink), log=log)
    # Returns the extractor's summary (truthy = a row was written); carries the
    # period end the aggregation back-half groups on.
    assert summary is not None and len(sink) == 1
    assert summary["reporting_period_end"] == "2026-10-31"
    kw = sink[0]
    assert kw["report_id"] == "rw-1"                 # bare key, matches weekly rows
    assert kw["doc_text"].startswith("[page 1]")     # the carried report text
    assert kw["country_iso3"] == "sdn" and kw["storage_iso3"] == "sdn"


def test_skips_a_record_without_doc_text():
    # A routed signal (no document body) has nothing to extract.
    sink: list = []
    summary = extract_report_datapoints(_rec(doc_text=None), report_id="x", deps=_deps(sink), log=log)
    assert summary is None and sink == []


def test_reused_report_returns_marker_without_re_extracting():
    # Already extracted at this schema version: no LLM re-pay (sink stays empty), but
    # the return is a non-None ``reused`` marker — NOT ``None`` — so the context path
    # still keys this country into its aggregation refresh on a rerun. A bare ``None``
    # here left totals stale after the weekly trigger retires (C-1661 P1).
    sink: list = []
    summary = extract_report_datapoints(_rec(), report_id="rw-1", deps=_deps(sink, already=True), log=log)
    assert summary == {"reused": True} and sink == []  # idempotent — no re-pay


def test_extraction_failure_is_isolated():
    summary = extract_report_datapoints(_rec(), report_id="rw-1", deps=_deps([], boom=True), log=log)
    assert summary is None  # logged, not raised — never breaks the KB/context write


def test_storage_iso3_falls_back_when_no_country():
    sink: list = []
    extract_report_datapoints(_rec(country_iso3=None), report_id="rw-1", deps=_deps(sink), log=log)
    assert sink[0]["country_iso3"] is None and sink[0]["storage_iso3"] == "sdn"


def test_datapoints_enabled_honors_the_kill_switch(monkeypatch):
    import types

    monkeypatch.setattr(
        "clear_pipeline.providers.guardrails.load_guardrails",
        lambda: types.SimpleNamespace(skip_contextualization=False),
    )
    assert dp.datapoints_enabled() is True
    monkeypatch.setattr(
        "clear_pipeline.providers.guardrails.load_guardrails",
        lambda: types.SimpleNamespace(skip_contextualization=True),
    )
    assert dp.datapoints_enabled() is False


def test_passes_publisher_attribution_to_the_extractor():
    # The weekly extractor resolves source attribution from the publisher; carry it.
    sink: list = []
    extract_report_datapoints(
        _rec(publisher_name="OCHA", publisher_homepage="https://ocha.org"),
        report_id="rw-1", deps=_deps(sink), log=log,
    )
    assert sink[0]["publisher_name"] == "OCHA" and sink[0]["publisher_homepage"] == "https://ocha.org"
