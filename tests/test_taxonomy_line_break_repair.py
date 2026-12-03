"""The chunker used to write long definitions back to Notion. Pure.

A truncation bug here would corrupt the taxonomy's source of truth, so the
round trip is asserted rather than assumed: Notion caps one rich_text run at
2000 characters, and reading joins the runs with no separator.
"""

import importlib.util
from pathlib import Path

import pytest

_PATH = Path(__file__).resolve().parent.parent / "scripts" / "restore_taxonomy_line_breaks.py"


def _load():
    """Import the script without running it (it has no import-time side effects
    beyond reading .env, and `__main__` is only entered when run directly)."""
    spec = importlib.util.spec_from_file_location("restore_line_breaks", _PATH)
    # Both are Optional in the stdlib's types, and a None here would surface as
    # an unrelated AttributeError three lines later.
    assert spec is not None and spec.loader is not None, f"cannot load {_PATH}"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


repair = _load()


@pytest.mark.parametrize("size", [0, 1, 1999, 2000, 2001, 4000, 14929])
def test_chunking_is_lossless_at_and_around_the_run_limit(size):
    text = "word " * (size // 5)
    text = text[:size]
    runs = repair.chunk(text)
    assert "".join(runs) == text
    assert all(len(r) <= 2000 for r in runs)


def test_the_longest_real_definition_fits_well_inside_notions_run_cap():
    runs = repair.chunk("x" * 14929)
    assert len(runs) == 8  # Notion allows 100
    assert "".join(runs) == "x" * 14929


def test_a_run_prefers_to_end_at_a_line_break_so_runs_match_the_structure():
    # A list whose items straddle the boundary should split between items.
    text = ("- item\n" * 400)[:2500]
    runs = repair.chunk(text)
    assert "".join(runs) == text
    assert runs[0].endswith("\n")


def test_text_with_no_separators_still_splits_rather_than_overflowing():
    runs = repair.chunk("a" * 5000)
    assert [len(r) for r in runs] == [2000, 2000, 1000]
    assert "".join(runs) == "a" * 5000


def test_a_definition_needing_more_runs_than_notion_allows_is_refused():
    with pytest.raises(SystemExit, match="over Notion's 100"):
        repair.chunk("a" * 300_000)
