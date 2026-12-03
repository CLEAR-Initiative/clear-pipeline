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
    # Round UP before slicing, then assert the length: `size // 5` rounds down,
    # so 1 built an empty string, 1999 built 1995 and 2001 built 2000 — none of
    # the three boundaries this test names were actually exercised.
    text = ("word " * ((size + 4) // 5))[:size]
    assert len(text) == size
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


# ── the guard that re-checks a page immediately before writing ──────────────
# The candidate list is built from one pass over the database and the writes
# then take minutes. Without this, an edit made in Notion during the run is
# overwritten with the artifact's older wording and reported as repaired.


def test_a_page_edited_while_the_run_is_in_flight_is_skipped_not_overwritten():
    target = "It can be:\n- a driver\n- a factor"
    edited_in_notion = "It can be: a driver, a factor, or something new entirely"
    assert repair.decide(edited_in_notion, target) == "skip"


def test_a_page_that_already_holds_the_target_is_left_alone():
    target = "It can be:\n- a driver"
    assert repair.decide(target, target) == "done"


def test_the_flattened_page_this_script_exists_for_is_written():
    target = "It can be:\n- a driver\n- a factor"
    flattened = "It can be: - a driver - a factor"
    assert repair.decide(flattened, target) == "write"


def test_a_page_differing_only_in_double_spaces_is_still_written():
    # Same words, different whitespace — the other half of what was lost on the
    # import into Notion, and safe to normalise.
    assert repair.decide("One thing.  Another.", "One thing. Another.") == "write"
