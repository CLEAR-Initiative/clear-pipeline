"""Source-neutral document primitives (C-1661): chunk → crop → segment.

``sectionize``/``attach_images`` are pure; ``crop_figures``'s I/O (detect, render,
hash, store) is injected so the orchestration is tested without a real PDF or S3.
Chunk-labelling is injected with a fake classifier (no LLM)."""

import sys
import types

import pytest

from clear_pipeline.providers import document as doc
from clear_pipeline.providers.document import ImageRef
from clear_pipeline.providers.router import RoutingDecision


def _chunk(i: int, text: str, *, page_start: int | None = None, page_end: int | None = None) -> dict:
    return {
        "chunk_index": i,
        "page_start": page_start if page_start is not None else i,
        "page_end": page_end if page_end is not None else i,
        "text": text,
    }


def _d(occurrence: bool, analysis: bool) -> RoutingDecision:
    return RoutingDecision(occurrence=occurrence, analysis=analysis, decided_by="test")


OCC, ANA, BOTH, NEITHER = _d(True, False), _d(False, True), _d(True, True), _d(False, False)


# ── sectionize: pure grouping ────────────────────────────────────────────────
def test_empty_input_is_no_segments():
    assert doc.sectionize([]) == []


def test_one_label_is_one_segment():
    chunks = [_chunk(0, "a"), _chunk(1, "b"), _chunk(2, "c")]
    segments = doc.sectionize([(c, OCC) for c in chunks])
    assert len(segments) == 1
    s = segments[0]
    assert (s.occurrence, s.analysis) == (True, False)
    assert len(s.chunks) == 3


def test_a_label_change_starts_a_new_segment():
    labelled = [(_chunk(0, "incident"), OCC), (_chunk(1, "incident2"), OCC),
                (_chunk(2, "trend"), ANA), (_chunk(3, "sitrep"), BOTH)]
    segments = doc.sectionize(labelled)
    assert [(s.occurrence, s.analysis) for s in segments] == [(True, False), (False, True), (True, True)]
    assert [len(s.chunks) for s in segments] == [2, 1, 1]


def test_non_adjacent_same_label_runs_stay_separate():
    labelled = [(_chunk(0, "a"), OCC), (_chunk(1, "b"), ANA), (_chunk(2, "c"), OCC)]
    segments = doc.sectionize(labelled)
    assert [(s.occurrence, s.analysis) for s in segments] == [(True, False), (False, True), (True, False)]


def test_neither_becomes_a_routes_nowhere_segment():
    segments = doc.sectionize([(_chunk(0, "boilerplate"), NEITHER)])
    assert len(segments) == 1 and segments[0].routes_nowhere


# ── Segment accessors ────────────────────────────────────────────────────────
def test_segment_text_pages_and_routing():
    chunks = [_chunk(0, "para one", page_start=2, page_end=2),
              _chunk(1, "para two", page_start=2, page_end=3)]
    [segment] = doc.sectionize([(c, BOTH) for c in chunks])
    assert segment.text == "para one\n\npara two"
    assert (segment.page_start, segment.page_end) == (2, 3)
    assert segment.routes_to_event and segment.routes_to_context and not segment.routes_nowhere
    assert segment.images == ()  # none attached yet


# ── label_chunks / segments_for: injected classifier ─────────────────────────
def test_label_chunks_uses_the_injected_classifier_in_order():
    chunks = [_chunk(0, "occ"), _chunk(1, "ana")]
    labelled = doc.label_chunks(chunks, classify=lambda text: OCC if text == "occ" else ANA)
    assert [d.labels for _, d in labelled] == [{"occurrence"}, {"analysis"}]
    assert [c["chunk_index"] for c, _ in labelled] == [0, 1]


def test_label_chunks_reuses_one_provider_across_chunks(monkeypatch):
    # The default classifier builds ONE provider for the whole report, not one per
    # chunk (which would reset the fallback circuit breaker between chunks — P2).
    import types

    import clear_pipeline.providers.llm as llm_mod

    made = {"n": 0}

    class _FakeProvider:
        def complete_structured(self, **_kw):
            return types.SimpleNamespace(occurrence=True, analysis=False)

    monkeypatch.setattr(llm_mod, "make_llm_provider", lambda _kind: (made.__setitem__("n", made["n"] + 1), _FakeProvider())[1])
    labelled = doc.label_chunks([_chunk(0, "a"), _chunk(1, "b"), _chunk(2, "c")])
    assert made["n"] == 1  # one provider for three chunks, not three
    assert all(d.occurrence for _, d in labelled)


def test_segments_for_drops_neither_segments_by_default():
    chunks = [_chunk(0, "keep-occ"), _chunk(1, "drop"), _chunk(2, "keep-ana")]
    label = {"keep-occ": OCC, "drop": NEITHER, "keep-ana": ANA}
    segments = doc.segments_for(chunks, classify=lambda text: label[text])
    assert [(s.occurrence, s.analysis) for s in segments] == [(True, False), (False, True)]
    kept = doc.segments_for(chunks, classify=lambda text: label[text], drop_nowhere=False)
    assert any(s.routes_nowhere for s in kept)


# ── attach_images: page-overlap join ─────────────────────────────────────────
def _ref(page: int, h: str = "h") -> ImageRef:
    return ImageRef(page=page, s3_key=f"s3://k/{page}/{h}", content_hash=h,
                    kind_hint="chart", is_full_page=False, bbox=(0.0, 0.0, 1.0, 1.0))


def test_attach_images_assigns_by_page_range():
    # One segment covers pages 1-2, another page 5.
    segs = doc.sectionize([
        (_chunk(0, "a", page_start=1, page_end=2), OCC),
        (_chunk(1, "b", page_start=5, page_end=5), ANA),
    ])
    out = doc.attach_images(segs, [_ref(2), _ref(5), _ref(9)])
    assert [r.page for r in out[0].images] == [2]   # page 2 ∈ [1,2]
    assert [r.page for r in out[1].images] == [5]   # page 5 ∈ [5,5]
    # page 9 matched nothing → not attached anywhere.
    assert all(r.page != 9 for s in out for r in s.images)


def test_attach_images_shared_page_goes_to_both_overlapping_segments():
    # Overlapping chunk page-ranges (as real overlapping chunks produce): a figure
    # on the shared page attaches to both segments; downstream dedupes by hash.
    segs = doc.sectionize([
        (_chunk(0, "a", page_start=1, page_end=3), OCC),
        (_chunk(1, "b", page_start=3, page_end=4), ANA),
    ])
    out = doc.attach_images(segs, [_ref(3)])
    assert out[0].images[0].page == 3 and out[1].images[0].page == 3


def test_segments_for_attaches_images_and_drops_nowhere_pages():
    chunks = [_chunk(0, "occ", page_start=1, page_end=1),
              _chunk(1, "junk", page_start=2, page_end=2)]
    label = {"occ": OCC, "junk": NEITHER}
    segs = doc.segments_for(chunks, classify=lambda t: label[t], images=[_ref(1), _ref(2)])
    # Only the occurrence segment survives; its page-1 image is attached; the
    # page-2 image fell away with the dropped neither-segment.
    assert len(segs) == 1
    assert [r.page for r in segs[0].images] == [1]


# ── crop_figures: injected detect/render/hash/store orchestration ────────────
class _Region:
    def __init__(self, bbox, *, is_full_page=False, kind_hint="chart"):
        self.bbox = bbox
        self.is_full_page = is_full_page
        self.kind_hint = kind_hint


class _Page:
    def __init__(self, regions, *, text="content", width=100.0, height=100.0):
        self._regions = regions
        self._text = text
        self.width = width
        self.height = height

    def extract_text(self):
        return self._text


def _render(page, bbox, *, is_full_page=False):
    return ("FULL" if is_full_page else f"R{tuple(round(x, 2) for x in bbox)}").encode()


def _hash(png: bytes) -> str:
    return png.decode()  # identity-ish: equal bytes → equal hash (tests dedupe)


def _store_into(sink: list):
    def store(png: bytes, page: int, h: str) -> str:
        sink.append((page, h))
        return f"s3://figs/{page}/{h}.png"
    return store


def _crop(pages, **kw):
    sink = kw.pop("_sink", None)
    store = kw.pop("store", None) or _store_into(sink if sink is not None else [])
    return doc.crop_figures(
        pages, store=store, detect=lambda p: p._regions,
        render=_render, hash_png=_hash, **kw,
    )


def test_crop_figures_stores_each_region_and_returns_refs():
    sink: list = []
    pages = [_Page([_Region((0, 0, 10, 10))]), _Page([_Region((20, 20, 40, 40))])]
    refs, n_nonempty = _crop(pages, _sink=sink)
    assert n_nonempty == 2
    assert [r.page for r in refs] == [1, 2]
    assert all(r.s3_key.startswith("s3://figs/") for r in refs)
    assert len(sink) == 2  # both stored


def test_crop_figures_dedupes_identical_crops_across_pages():
    # Same bbox on same-size pages → identical rendered bytes → one stored.
    sink: list = []
    pages = [_Page([_Region((0, 0, 10, 10))]), _Page([_Region((0, 0, 10, 10))])]
    refs, _ = _crop(pages, _sink=sink)
    assert len(refs) == 1 and len(sink) == 1


def test_crop_figures_counts_blank_pages_but_skips_their_capture():
    pages = [_Page([_Region((0, 0, 10, 10))], text=""),  # blank → not counted
             _Page([_Region((5, 5, 9, 9))], text="x")]
    refs, n_nonempty = _crop(pages)
    assert n_nonempty == 1  # only the page with text
    assert len(refs) == 2   # a blank page can still carry a figure


def test_crop_figures_respects_limit_but_still_counts_pages():
    pages = [_Page([_Region((0, 0, 1, 1)), _Region((2, 2, 3, 3))]),
             _Page([_Region((4, 4, 5, 5))])]
    refs, n_nonempty = _crop(pages, limit=1)
    assert len(refs) == 1 and n_nonempty == 2


def test_crop_figures_page_offset_shifts_page_numbers():
    refs, _ = _crop([_Page([_Region((0, 0, 1, 1))])], page_offset=10)
    assert refs[0].page == 11


def test_crop_figures_full_page_region_has_no_bbox():
    refs, _ = _crop([_Page([_Region(None, is_full_page=True)])])
    assert refs[0].is_full_page and refs[0].bbox is None


def test_crop_figures_shares_seen_hashes_across_calls():
    seen: set = set()
    pages = [_Page([_Region((0, 0, 10, 10))])]
    r1, _ = _crop(pages, seen_hashes=seen)
    r2, _ = _crop(pages, seen_hashes=seen)  # same crop, same shared set
    assert len(r1) == 1 and len(r2) == 0


def test_crop_figures_isolates_a_failing_region():
    def boom_render(page, bbox, *, is_full_page=False):
        if bbox and bbox[0] > 150:  # the far-right region; survives bbox padding
            raise RuntimeError("render blew up")
        return _render(page, bbox, is_full_page=is_full_page)

    pages = [_Page([_Region((200, 200, 300, 300)), _Region((0, 0, 10, 10))])]
    refs, _ = doc.crop_figures(
        pages, store=_store_into([]), detect=lambda p: p._regions,
        render=boom_render, hash_png=_hash,
    )
    assert len(refs) == 1  # the bad region skipped, the good one kept


class _ClosablePage(_Page):
    def __init__(self, regions, log: list, name: str, **kw):
        super().__init__(regions, **kw)
        self._log = log
        self._name = name

    def extract_text(self):
        self._log.append(("read", self._name))
        return super().extract_text()

    def close(self):
        self._log.append(("close", self._name))


def _closable(log: list, count: int, regions=None):
    return [
        _ClosablePage(
            regions if regions is not None else [_Region((i * 20, 0, i * 20 + 10, 10))],
            log, f"p{i}",
        )
        for i in range(count)
    ]


def test_every_page_is_closed_once_the_crop_has_finished_with_it():
    log: list = []
    pages = _closable(log, 3)

    refs, n_nonempty = _crop(doc.closing_pages(pages))

    assert n_nonempty == 3
    assert len(refs) == 3
    assert [name for kind, name in log if kind == "close"] == ["p0", "p1", "p2"]


def test_a_page_is_closed_only_after_it_has_been_read():
    log: list = []

    _crop(doc.closing_pages(_closable(log, 2)))

    assert log == [("read", "p0"), ("close", "p0"), ("read", "p1"), ("close", "p1")]


def test_the_pages_past_the_figure_cap_are_closed_too():
    log: list = []

    refs, n_nonempty = _crop(doc.closing_pages(_closable(log, 4)), limit=1)

    assert len(refs) == 1
    assert n_nonempty == 4
    assert [name for kind, name in log if kind == "close"] == ["p0", "p1", "p2", "p3"]


def test_the_open_page_is_closed_when_the_consumer_raises():
    log: list = []
    pages = _closable(log, 3)

    def boom(page):
        if page._name == "p1":
            raise RuntimeError("consumer blew up")
        return bool(page.extract_text())

    with pytest.raises(RuntimeError, match="consumer blew up"):
        doc.crop_figures(
            doc.closing_pages(pages), store=_store_into([]), detect=lambda p: p._regions,
            render=_render, hash_png=_hash, page_nonempty=boom,
        )

    assert [name for kind, name in log if kind == "close"] == ["p0", "p1"]


def test_crop_pdf_bytes_passes_its_pages_through_the_closing_wrapper(monkeypatch):
    log: list = []
    pages = _closable(log, 2)

    class _Pdf:
        def __init__(self, opened):
            self.pages = opened

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    fake_pdfplumber = types.SimpleNamespace(open=lambda stream: _Pdf(pages))
    monkeypatch.setitem(sys.modules, "pdfplumber", fake_pdfplumber)

    seen: dict = {}

    def spy(pdf_pages, **kw):
        seen["is_generator"] = isinstance(pdf_pages, types.GeneratorType)
        return list(pdf_pages), 0

    monkeypatch.setattr(doc, "crop_figures", spy)
    doc.crop_pdf_bytes(b"%PDF-1.7", store=_store_into([]))

    assert seen["is_generator"] is True
    assert [name for kind, name in log if kind == "close"] == ["p0", "p1"]
