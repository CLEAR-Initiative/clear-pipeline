import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "check_no_comments_in_pr.py"
SPEC = importlib.util.spec_from_file_location("check_no_comments_in_pr", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)


def test_comment_on_an_added_line_is_found():
    assert check.comments("x = 1  # hi\n", {1}) == [1]


def test_comment_on_a_line_not_added_is_ignored():
    assert check.comments("x = 1  # hi\n", {2}) == []


def test_hash_inside_a_string_is_not_a_comment():
    assert check.comments('s = "# hi"\n', {1}) == []


def test_bare_marker_passes_and_marker_with_a_reason_does_not():
    assert check.comments("x = 1  # noqa: E501\n", {1}) == []
    assert check.comments("x = 1  # noqa: E501 too long\n", {1}) == [1]


def test_only_markers_ruff_can_prove_unused_pass():
    assert check.comments("x = 1  # noqa\n", {1}) == []
    assert check.comments("# ruff: noqa: F401\nx = 1\n", {1}) == []
    assert check.comments("# ruff: noqa\nx = 1\n", {1}) == [1]
    assert check.comments("x = 1  # fmt: skip\n", {1}) == [1]
    assert check.comments("x = 1  # pyright: ignore\n", {1}) == [1]
    assert check.comments("x = 1  # type: ignore[misc]  # noqa: F401\n", {1}) == [1]


def test_shebang_and_coding_lines_are_not_comments():
    src = "#!/usr/bin/env python\n# -*- coding: utf-8 -*-\nx = 1\n"
    assert check.comments(src, {1, 2, 3}) == []


def test_docstring_is_found_when_only_its_last_line_is_added():
    src = 'def f():\n    """a\n    b"""\n'
    assert check.docstrings(src, {3}) == [2]


def test_string_argument_is_not_a_docstring():
    assert check.docstrings('print("a")\n', {1}) == []


def test_added_lines_reads_the_new_side_of_each_hunk():
    diff = "+++ b/src/a.py\n@@ -1,0 +2,3 @@\n@@ -9 +12 @@\n"
    assert check.added_lines(diff) == {"src/a.py": {2, 3, 4, 12}}


def test_hunk_that_only_deletes_adds_no_line():
    assert check.added_lines("+++ b/src/a.py\n@@ -5,2 +4,0 @@\n") == {}


def test_deleted_file_adds_no_line():
    assert check.added_lines("+++ /dev/null\n@@ -1,3 +0,0 @@\n") == {}
