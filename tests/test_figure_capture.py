"""Figure-capture back-half (C-1661): fetch stored crops → transcribe → enrich →
upsert ``report_figures``. All I/O is injected via ``FigureDeps`` so the
orchestration — dedupe by hash, the per-report cap, never-wipe-on-empty, and
per-figure error isolation — is exercised without S3, a vision model or clear-api.
"""

import logging

from clear_pipeline.defs.knowledgebase import figure_capture as fc
from clear_pipeline.defs.knowledgebase.figure_capture import FigureDeps, capture_report_figures
from clear_pipeline.providers.document import ImageRef

log = logging.getLogger("test")


# ── fakes ────────────────────────────────────────────────────────────────────
class _T:
    """A stand-in FigureTranscription: just the attributes the builder reads."""

    def __init__(self, kind="chart", title="Title", description="Desc", source="OCHA"):
        self.kind, self.title, self.description, self.source = kind, title, description, source

    def model_dump(self):
        return {"kind": self.kind, "title": self.title}


class _Loc:
    def __init__(self, pcode=None):
        self.pcode = pcode


class _Params:
    def __init__(self, locations=None, event_types=None, need_sectors=None, ts=None, te=None):
        self.locations = locations or []
        self.event_types = event_types or []
        self.need_sectors = need_sectors or []
        self.time_range_start = ts
        self.time_range_end = te


def _ref(page, h, *, full=False, kind="chart") -> ImageRef:
    return ImageRef(
        page=page, s3_key=f"s3://figs/{page}/{h}.png", content_hash=h,
        kind_hint=kind, is_full_page=full, bbox=None if full else (1.0, 2.0, 3.0, 4.0),
    )


def _deps(*, upsert_sink, transcribe=None, fetch=None, enrich=None,
          resolve_source=None, resolve_location=None, max_figures=40):
    def _upsert(**kw):
        upsert_sink.append(kw)
        return {"count": len(kw["figures"])}

    return FigureDeps(
        fetch_png=fetch or (lambda key: b"PNG:" + key.encode()),
        transcribe=transcribe or (lambda **_kw: _T()),
        enrich=enrich or (lambda _t: _Params()),
        resolve_source=resolve_source or (lambda _t: None),
        resolve_location=resolve_location or (lambda _ref: None),
        upsert=_upsert,
        max_figures=max_figures,
    )


def _capture(images, deps):
    """Returns ``(written, rows)`` — the count and the ReportFigureInput rows."""
    return capture_report_figures(
        report_id="reliefweb:rw-1", report_title="A Report",
        source_url="https://x/rw-1", images=images, deps=deps, log=log,
    )


# ── happy path + shape ───────────────────────────────────────────────────────
def test_captures_each_figure_and_upserts_once():
    sink: list = []
    n, rows = _capture([_ref(2, "a"), _ref(5, "b")], _deps(upsert_sink=sink))
    assert n == 2
    assert len(sink) == 1  # one upsert for the report
    figs = sink[0]["figures"]
    assert [f["pageNumber"] for f in figs] == [2, 5]
    assert sink[0]["report_id"] == "reliefweb:rw-1"  # source-qualified, joins the chunks
    # The returned rows are the ReportFigureInput rows that landed (for the inline
    # KB merge the caller does next).
    assert rows == figs


def test_figure_input_shape_carries_bbox_and_transcription():
    sink: list = []
    _capture([_ref(3, "a")], _deps(upsert_sink=sink))
    f = sink[0]["figures"][0]
    assert f["s3Key"] == "s3://figs/3/a.png"
    assert f["bbox"] == [1.0, 2.0, 3.0, 4.0] and f["isFullPage"] is False
    assert f["kind"] == "chart" and f["transcription"] == {"kind": "chart", "title": "Title"}


def test_full_page_region_has_empty_bbox():
    sink: list = []
    _capture([_ref(1, "a", full=True)], _deps(upsert_sink=sink))
    assert sink[0]["figures"][0]["bbox"] == [] and sink[0]["figures"][0]["isFullPage"] is True


# ── dedupe / cap ─────────────────────────────────────────────────────────────
def test_dedupes_same_hash_across_segments():
    # The same figure attaches to two overlapping segments → two ImageRefs with
    # one content_hash; the store wants it once.
    sink: list = []
    n, rows = _capture([_ref(3, "dup"), _ref(3, "dup")], _deps(upsert_sink=sink))
    assert n == 1 and len(sink[0]["figures"]) == 1 and len(rows) == 1


def test_respects_per_report_cap():
    sink: list = []
    n, rows = _capture([_ref(1, "a"), _ref(2, "b"), _ref(3, "c")],
                       _deps(upsert_sink=sink, max_figures=2))
    assert n == 2 and len(sink[0]["figures"]) == 2 and len(rows) == 2


# ── never wipe on empty ──────────────────────────────────────────────────────
def test_all_fetches_fail_means_no_upsert():
    # #142-B: upsertReportFigures deletes-then-inserts, so an empty capture must
    # NOT send [] (it would wipe the report's existing figures).
    def _boom(_key):
        raise RuntimeError("s3 down")

    sink: list = []
    n, rows = _capture([_ref(1, "a"), _ref(2, "b")], _deps(upsert_sink=sink, fetch=_boom))
    assert n == 0 and rows == [] and sink == []  # no upsert attempted


def test_no_images_means_no_upsert():
    sink: list = []
    n, rows = _capture([], _deps(upsert_sink=sink))
    assert n == 0 and rows == [] and sink == []


# ── best-effort isolation ────────────────────────────────────────────────────
def test_failed_transcription_still_stores_with_hint_kind():
    # Vision failed (None) → the crop is still stored; kind falls back to the hint
    # ('table' → table, else infographic), transcription is null.
    sink: list = []
    n, _rows = _capture([_ref(4, "a", kind="table")],
                        _deps(upsert_sink=sink, transcribe=lambda **_k: None))
    assert n == 1
    f = sink[0]["figures"][0]
    assert f["kind"] == "table" and f["transcription"] is None


def test_transcription_raising_is_isolated_not_fatal():
    def _raise(**_kw):
        raise RuntimeError("model blew up")

    sink: list = []
    n, _rows = _capture([_ref(1, "a")], _deps(upsert_sink=sink, transcribe=_raise))
    assert n == 1 and sink[0]["figures"][0]["transcription"] is None


def test_enrichment_tags_flow_onto_the_row():
    params = _Params(
        locations=[_Loc(pcode="SD01"), _Loc(pcode="SD02")],
        event_types=["flood"], need_sectors=["wash"], ts="2024-01-01", te="2024-02-01",
    )
    # First location resolves to an id, the second stays an unresolved pcode.
    resolve = {"SD01": "loc-1"}.get

    sink: list = []
    _capture([_ref(1, "a")], _deps(
        upsert_sink=sink, enrich=lambda _t: params,
        resolve_location=lambda ref: resolve(ref.pcode),
        resolve_source=lambda _t: "src-9",
    ))
    f = sink[0]["figures"][0]
    assert f["locationIds"] == ["loc-1"] and f["locationPcodes"] == ["SD02"]
    assert f["eventTypes"] == ["flood"] and f["needSectors"] == ["wash"]
    assert f["timeRangeStart"] == "2024-01-01" and f["sourceId"] == "src-9"


def test_upsert_failure_returns_zero_not_raise():
    def _boom(**_kw):
        raise RuntimeError("clear-api 500")

    deps = _deps(upsert_sink=[])
    deps = FigureDeps(
        fetch_png=deps.fetch_png, transcribe=deps.transcribe, enrich=deps.enrich,
        resolve_source=deps.resolve_source, resolve_location=deps.resolve_location,
        upsert=_boom,
    )
    n, rows = _capture([_ref(1, "a")], deps)
    assert n == 0 and rows == []


# ── gate ─────────────────────────────────────────────────────────────────────
def test_figures_enabled_reads_the_module_gate(monkeypatch):
    monkeypatch.setattr(fc, "_CAPTURE_FIGURES", True)
    assert fc.figures_enabled() is True
    monkeypatch.setattr(fc, "_CAPTURE_FIGURES", False)
    assert fc.figures_enabled() is False
