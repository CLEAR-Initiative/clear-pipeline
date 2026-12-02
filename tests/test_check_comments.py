import importlib.util
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location(
    "check_comments", Path(__file__).resolve().parent.parent / "scripts" / "check_comments.py"
)
check_comments = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(check_comments)

SOURCE = '''#!/usr/bin/env python
"""Module docstring."""

import os  # why os


# a banner
class Empty(Exception):
    """Only a docstring."""


def f():
    """Two
    lines."""
    try:
        return os.sep
    except Exception:  # noqa: BLE001 - keep going
        return None  # type: ignore[return-value]
'''

STRIPPED = '''#!/usr/bin/env python

import os


class Empty(Exception):
    pass


def f():
    try:
        return os.sep
    except Exception:  # noqa: BLE001
        return None  # type: ignore[return-value]
'''


def test_strip_keeps_code_and_bare_pragmas_only():
    assert check_comments.strip(SOURCE) == STRIPPED


def test_count_skips_bare_pragmas_and_shebang():
    assert check_comments.count(SOURCE) == 6
    assert check_comments.count(STRIPPED) == 0


def test_docstring_only_module_becomes_empty():
    assert check_comments.strip('"""Only a docstring."""\n') == ""
