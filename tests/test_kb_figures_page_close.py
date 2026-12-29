import sys
import types
from typing import cast

import pytest
from dagster import AssetExecutionContext

from clear_pipeline.defs.knowledgebase import figures as fig


class _Page:
    def __init__(self, name, log, regions=()):
        self.name = name
        self.width = 100.0
        self.height = 100.0
        self._log = log
        self._regions = list(regions)

    def close(self):
        self._log.append(("close", self.name))


class _Region:
    def __init__(self, bbox, kind_hint="table"):
        self.bbox = bbox
        self.kind_hint = kind_hint
        self.is_full_page = False


class _Pdf:
    def __init__(self, pages):
        self.pages = pages

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


class _S3:
    def get_object(self, **_kw):
        raise AssertionError("_capture_pdf must not fetch from S3")

    def put_object(self, **_kw):
        return {}


class _Log:
    def info(self, *_a, **_k):
        pass

    def warning(self, *_a, **_k):
        pass


class _Context:
    log = _Log()


def _pages(log, count, with_regions=True):
    return [
        _Page(f"p{i}", log, [_Region((i * 10, 0, i * 10 + 5, 5))] if with_regions else [])
        for i in range(count)
    ]


@pytest.fixture
def capture(monkeypatch):
    log: list[tuple[str, str]] = []
    monkeypatch.setenv("S3_BUCKET", "bucket")
    monkeypatch.setattr(fig, "_s3_client", lambda: _S3())
    monkeypatch.setattr(fig, "figures_prefix", lambda iso3: f"figures/{iso3}")
    monkeypatch.setattr(fig, "detect_figure_regions", lambda page: page._regions)
    monkeypatch.setattr(fig, "pad_bbox", lambda bbox, _w, _h: bbox)
    monkeypatch.setattr(fig, "image_hash", lambda png: png.decode())
    monkeypatch.setattr(fig, "figure_s3_key", lambda prefix, rid, page_num, _png: f"{prefix}/{rid}/{page_num}.png")
    monkeypatch.setattr(fig, "transcribe_figure", lambda **_kw: None)
    monkeypatch.setattr(
        fig, "render_region_png",
        lambda page, _bbox, is_full_page=False: b"png-" + page.name.encode(),
    )

    def _content(page):
        log.append(("read", page.name))
        return "text", "", "text"

    monkeypatch.setattr(fig, "page_extracted_content", _content)

    def _run(pages, *, remaining=40):
        module = types.SimpleNamespace(open=lambda _stream: _Pdf(pages))
        monkeypatch.setitem(sys.modules, "pdfplumber", module)
        return fig._capture_pdf(
            cast(AssetExecutionContext, _Context()), b"%PDF-stub",
            report_id="4244065", iso3="sdn", page_offset=0,
            seen_hashes=set(), remaining=remaining,
        )

    return _run, log


def test_every_page_is_closed_once_the_capture_has_finished_with_it(capture):
    run, log = capture
    out, n_nonempty = run(_pages(log, 3))
    assert len(out) == 3
    assert n_nonempty == 3
    assert [name for kind, name in log if kind == "close"] == ["p0", "p1", "p2"]


def test_a_page_is_closed_only_after_it_has_been_read(capture):
    run, log = capture
    run(_pages(log, 2))
    assert log == [("read", "p0"), ("close", "p0"), ("read", "p1"), ("close", "p1")]


def test_the_pages_past_the_figure_cap_are_closed_too(capture):
    run, log = capture
    out, n_nonempty = run(_pages(log, 4), remaining=1)
    assert len(out) == 1
    assert n_nonempty == 4
    assert [name for kind, name in log if kind == "close"] == ["p0", "p1", "p2", "p3"]


def test_a_page_whose_figure_detection_fails_is_still_closed(capture, monkeypatch):
    run, log = capture

    def _boom(_page):
        raise RuntimeError("detect exploded")

    monkeypatch.setattr(fig, "detect_figure_regions", _boom)
    out, _ = run(_pages(log, 3))
    assert out == []
    assert [name for kind, name in log if kind == "close"] == ["p0", "p1", "p2"]
