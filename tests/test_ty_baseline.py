"""Tests for scripts/ty_baseline.py, the CI gate on new ty diagnostics (clear #1760)."""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "ty_baseline.py"
_spec = importlib.util.spec_from_file_location("ty_baseline", _SCRIPT)
assert _spec is not None and _spec.loader is not None
ty_baseline = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ty_baseline)

_TWO_ERRORS = (
    "src/a.py:1:1: error[invalid-return-type] Return type does not match\n"
    "src/a.py:9:3: error[invalid-return-type] Return type does not match\n"
    "tests/b.py:4:2: warning[unused-ignore-comment] Unused blanket ignore\n"
    "Found 3 diagnostics\n"
)


class _Runner:
    """Runs main() against a fake ty output and a baseline in tmp_path."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
        self.monkeypatch = monkeypatch
        self.baseline = tmp_path / "ty-baseline.json"
        monkeypatch.setattr(ty_baseline, "BASELINE", self.baseline)

    def __call__(self, stdout: str, *, returncode: int = 0, args: tuple[str, ...] = ()) -> int:
        def fake_run(cmd, **_kwargs):
            return subprocess.CompletedProcess(cmd, returncode, stdout=stdout, stderr="")

        self.monkeypatch.setattr(ty_baseline.subprocess, "run", fake_run)
        self.monkeypatch.setattr(sys, "argv", ["ty_baseline.py", *args])
        return ty_baseline.main()


@pytest.fixture
def run(monkeypatch, tmp_path) -> _Runner:
    return _Runner(monkeypatch, tmp_path)


def test_update_writes_counts_per_file_and_rule(run):
    assert run(_TWO_ERRORS, args=("--update",)) == 0
    assert json.loads(run.baseline.read_text()) == {
        "src/a.py error[invalid-return-type]": 2,
        "tests/b.py warning[unused-ignore-comment]": 1,
    }


def test_unchanged_counts_pass(run, capsys):
    run(_TWO_ERRORS, args=("--update",))
    assert run(_TWO_ERRORS) == 0
    assert "none new" in capsys.readouterr().out


def test_new_diagnostic_fails(run, capsys):
    run(_TWO_ERRORS, args=("--update",))
    extra = "src/c.py:2:2: error[unresolved-attribute] No attribute\n" + _TWO_ERRORS
    assert run(extra) == 1
    assert "+1  src/c.py error[unresolved-attribute]" in capsys.readouterr().out


def test_moved_line_still_passes(run):
    run(_TWO_ERRORS, args=("--update",))
    assert run(_TWO_ERRORS.replace("src/a.py:9:3", "src/a.py:40:3")) == 0


def test_fixed_diagnostic_passes_and_suggests_update(run, capsys):
    run(_TWO_ERRORS, args=("--update",))
    fewer = "src/a.py:1:1: error[invalid-return-type] Return type does not match\nFound 1 diagnostic\n"
    assert run(fewer) == 0
    assert "2 baseline diagnostics are fixed" in capsys.readouterr().out


def test_clean_run_passes(run):
    run(_TWO_ERRORS, args=("--update",))
    assert run("All checks passed!\n") == 0


@pytest.mark.parametrize(
    ("stdout", "returncode"),
    [("", 0), ("src/a.py:1:1: error[x] y\n", 0), ("Found 1 diagnostic\n", 2)],
    ids=["no-output", "no-summary", "nonzero-exit"],
)
def test_failed_ty_run_fails(run, stdout, returncode):
    run.baseline.write_text("{}")
    with pytest.raises(SystemExit) as exc:
        run(stdout, returncode=returncode)
    assert exc.value.code != 0
