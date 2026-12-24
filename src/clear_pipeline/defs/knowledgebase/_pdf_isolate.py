from __future__ import annotations

import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from typing import TYPE_CHECKING, Callable

from clear_pipeline.defs.knowledgebase._pdf_extract import (
    extract_pages,
    extract_pages_pypdf,
)

if TYPE_CHECKING:
    from logging import Logger

_MP_SPAWN = multiprocessing.get_context("spawn")


def extract_pages_isolated(
    pdf_bytes: bytes, fn: Callable[[bytes], list[dict]] = extract_pages,
) -> list[dict]:
    with ProcessPoolExecutor(max_workers=1, mp_context=_MP_SPAWN) as pool:
        return pool.submit(fn, pdf_bytes).result()


def extract_pages_resilient(pdf_bytes: bytes, *, log: Logger | None = None) -> list[dict]:
    try:
        return extract_pages_isolated(pdf_bytes, extract_pages)
    except Exception as exc:
        if log:
            log.warning("pdfplumber failed — retrying with pypdf: %s", exc)
    pages = extract_pages_isolated(pdf_bytes, extract_pages_pypdf)
    if log:
        log.info("pypdf fallback extracted %d page(s)", len(pages))
    return pages
