import logging
import multiprocessing
from inspect import signature

import pytest

from clear_pipeline.defs.knowledgebase import _pdf_isolate
from clear_pipeline.defs.knowledgebase._pdf_extract import extract_pages, extract_pages_pypdf

_PAGES = [{"page_num": 1, "text": "a page"}]


class _RecordingPool:
    built: list[dict] = []

    def __init__(self, **kwargs):
        _RecordingPool.built.append(kwargs)
        self.submitted: list = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def submit(self, fn, *args):
        self.submitted.append((fn, args))
        return _Future(fn(*args))


class _Future:
    def __init__(self, value):
        self._value = value

    def result(self):
        return self._value


@pytest.fixture(autouse=True)
def _reset_pools():
    _RecordingPool.built = []
    yield
    _RecordingPool.built = []


def test_each_pdf_is_parsed_in_a_fresh_single_worker_spawn_pool(monkeypatch):
    monkeypatch.setattr(_pdf_isolate, "ProcessPoolExecutor", _RecordingPool)

    assert _pdf_isolate.extract_pages_isolated(b"%PDF-1", lambda b: _PAGES) == _PAGES
    assert _pdf_isolate.extract_pages_isolated(b"%PDF-2", lambda b: _PAGES) == _PAGES

    assert len(_RecordingPool.built) == 2
    for built in _RecordingPool.built:
        assert built["max_workers"] == 1
        assert built["mp_context"] is _pdf_isolate._MP_SPAWN


def test_the_worker_starts_from_a_clean_interpreter_not_a_fork():
    assert _pdf_isolate._MP_SPAWN.get_start_method() == "spawn"
    assert _pdf_isolate._MP_SPAWN is not multiprocessing.get_context("fork")


def test_the_default_parser_is_pdfplumber(monkeypatch):
    monkeypatch.setattr(_pdf_isolate, "ProcessPoolExecutor", _RecordingPool)
    assert signature(_pdf_isolate.extract_pages_isolated).parameters["fn"].default is extract_pages


def test_a_pdfplumber_failure_falls_back_to_pypdf(monkeypatch, caplog):
    calls: list = []

    def fake(pdf_bytes, fn=extract_pages):
        calls.append(fn)
        if fn is extract_pages:
            raise MemoryError("worker died")
        return _PAGES

    monkeypatch.setattr(_pdf_isolate, "extract_pages_isolated", fake)

    with caplog.at_level(logging.INFO):
        pages = _pdf_isolate.extract_pages_resilient(b"%PDF", log=logging.getLogger("t"))

    assert pages == _PAGES
    assert calls == [extract_pages, extract_pages_pypdf]
    assert "retrying with pypdf" in caplog.text


def test_the_fallback_runs_in_its_own_worker_too(monkeypatch):
    monkeypatch.setattr(_pdf_isolate, "ProcessPoolExecutor", _RecordingPool)
    monkeypatch.setattr(_pdf_isolate, "extract_pages", _raise_memory_error)
    monkeypatch.setattr(_pdf_isolate, "extract_pages_pypdf", lambda b: _PAGES)

    assert _pdf_isolate.extract_pages_resilient(b"%PDF") == _PAGES
    assert len(_RecordingPool.built) == 2


def test_a_pdf_that_defeats_both_parsers_raises_so_the_caller_skips_it(monkeypatch):
    def fake(pdf_bytes, fn=extract_pages):
        raise MemoryError("worker died")

    monkeypatch.setattr(_pdf_isolate, "extract_pages_isolated", fake)

    with pytest.raises(MemoryError):
        _pdf_isolate.extract_pages_resilient(b"%PDF")


def test_resilient_parsing_needs_no_logger(monkeypatch):
    monkeypatch.setattr(_pdf_isolate, "extract_pages_isolated", lambda b, fn=extract_pages: _PAGES)
    assert _pdf_isolate.extract_pages_resilient(b"%PDF") == _PAGES


def _raise_memory_error(pdf_bytes):
    raise MemoryError("worker died")
