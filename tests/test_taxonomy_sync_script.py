"""The sync script's decisions, with Notion and S3 faked.

`taxonomy_sync.py` is tested as a pure module elsewhere. What is tested here is
the part that only exists in the script: when it writes the identity sidecar,
and what it tells the operator to run next. Both were wrong in ways no unit
test of the pure module could see (clear #1855, review on PR #293).
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

from clear_pipeline.defs.analysis import taxonomy_sync as tsync

from .test_taxonomy_sync import group_row, item_row, minimal_rows

REPO = Path(__file__).resolve().parent.parent


def _load_script():
    path = REPO / "scripts" / "sync_taxonomy_from_notion.py"
    spec = importlib.util.spec_from_file_location("sync_taxonomy", path)
    assert spec is not None and spec.loader is not None, f"cannot load {path}"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


sync = _load_script()


@pytest.fixture
def notion_matches_s3(monkeypatch):
    """Notion and the store agree — today's real situation, and the case that
    used to skip writing the baseline."""
    rows_l1l2, rows_l3 = minimal_rows()
    stored = tsync.build_document(rows_l1l2, rows_l3, source=sync.SOURCE)
    return _wire(monkeypatch, rows_l1l2, rows_l3, stored=stored, identity=None)


def _wire(monkeypatch, rows_l1l2, rows_l3, *, stored, identity):
    monkeypatch.setenv("S3_BUCKET", "a-bucket")
    monkeypatch.setattr(
        sync.notion, "query_database",
        lambda db, **kw: rows_l1l2 if db == tsync.L1_L2_DATABASE else rows_l3,
    )
    monkeypatch.setattr(sync, "s3_client", lambda *a, **k: object())

    def fake_read(_s3, _bucket, key, *, required):
        return stored if key == sync.ARTIFACT_KEY else identity

    monkeypatch.setattr(sync, "_read_s3_json", fake_read)
    return rows_l1l2, rows_l3


def _run(monkeypatch, *args: str) -> int:
    monkeypatch.setattr("sys.argv", ["sync_taxonomy_from_notion.py", *args])
    return sync.main()


def test_a_run_that_finds_no_changes_still_writes_the_identity_baseline(
    notion_matches_s3, monkeypatch, tmp_path, capsys
):
    """The finding: the early `return 0` for an empty diff skipped the sidecar,
    so the first run against matching content — the only cheap moment to
    capture the baseline — saved nothing, and the next rename was undetectable.
    """
    assert _run(monkeypatch, "--out", str(tmp_path)) == 0

    written = tmp_path / sync.IDENTITY_NAME
    assert written.is_file(), "no sidecar written on a no-change run"
    assert json.loads(written.read_text()) == {
        "p1": "pillars_1d/casualties",
        "p2": "pillars_1d/casualties/dead",
        "p3": "pillars_1d/casualties/dead/bereaved",
    }
    # The artifact itself is NOT written: it would be identical to the store.
    assert not (tmp_path / "taxonomy.json").exists()
    assert "no sidecar in S3 yet" in capsys.readouterr().out


def test_a_no_change_run_without_out_writes_nothing(
    notion_matches_s3, monkeypatch, tmp_path
):
    """`--out` stays the switch between looking and writing."""
    assert _run(monkeypatch) == 0
    assert list(tmp_path.iterdir()) == []


def test_a_sidecar_already_matching_the_store_is_not_rewritten(
    monkeypatch, tmp_path
):
    rows_l1l2, rows_l3 = minimal_rows()
    stored = tsync.build_document(rows_l1l2, rows_l3, source=sync.SOURCE)
    identity = {
        "p1": "pillars_1d/casualties",
        "p2": "pillars_1d/casualties/dead",
        "p3": "pillars_1d/casualties/dead/bereaved",
    }
    _wire(monkeypatch, rows_l1l2, rows_l3, stored=stored, identity=identity)
    assert _run(monkeypatch, "--out", str(tmp_path)) == 0
    assert not (tmp_path / sync.IDENTITY_NAME).exists()


def test_the_next_step_builds_the_schemas_from_the_candidate_not_the_store(
    monkeypatch, tmp_path, capsys
):
    """The finding: the printed command passed only `--out`, but
    `build_node_schemas.py` reads the taxonomy through `get_taxonomy()`. A new
    or renamed node would get no registry entry, and the upload would then
    refuse — after the operator had followed the instructions exactly.
    """
    rows_l1l2, rows_l3 = minimal_rows()
    stored = tsync.build_document(rows_l1l2, rows_l3, source=sync.SOURCE)
    # One node added in Notion, so the diff is not empty and the candidate is
    # written along with the next-step instructions.
    rows_l1l2 = [*rows_l1l2, group_row("p4", level=2, name="Injured", l1="Casualties")]
    rows_l3 = [*rows_l3, item_row("p5", name="Burns", l1="Casualties", l2="Injured")]
    _wire(monkeypatch, rows_l1l2, rows_l3, stored=stored, identity=None)

    assert _run(monkeypatch, "--out", str(tmp_path)) == 0
    out = capsys.readouterr().out
    assert (tmp_path / "taxonomy.json").is_file()
    assert f"CLEAR_ARTIFACTS_DIR={tmp_path} uv run python scripts/build_node_schemas.py" in out
    assert "build_node_schemas.py --out" not in out


def test_a_key_move_refuses_to_write_the_candidate(monkeypatch, tmp_path, capsys):
    """Unchanged behaviour, pinned here because the sidecar now gets written
    before this refusal: the candidate must still not appear."""
    rows_l1l2, rows_l3 = minimal_rows()
    stored = tsync.build_document(rows_l1l2, rows_l3, source=sync.SOURCE)
    renamed_l1l2 = [
        group_row("p1", level=1, name="Casualties", l1="Casualties"),
        group_row("p2", level=2, name="Deceased", l1="Casualties"),
    ]
    renamed_l3 = [item_row("p3", name="Bereaved", l1="Casualties", l2="Deceased")]
    identity = {
        "p1": "pillars_1d/casualties",
        "p2": "pillars_1d/casualties/dead",
        "p3": "pillars_1d/casualties/dead/bereaved",
    }
    _wire(monkeypatch, renamed_l1l2, renamed_l3, stored=stored, identity=identity)

    assert _run(monkeypatch, "--out", str(tmp_path)) == 2
    assert not (tmp_path / "taxonomy.json").exists()
    assert "KEY MOVES" in capsys.readouterr().out
