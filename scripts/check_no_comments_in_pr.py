from __future__ import annotations

import argparse
import ast
import io
import json
import re
import subprocess
import sys
import tokenize
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PATHSPECS = ("src/*.py", "tests/*.py")
RUFF_VERSION = "0.16.9"
HUNK = re.compile(r"^@@ -\S+ \+(\d+)(?:,(\d+))? @@")
CODES = r"[A-Z]+[0-9]+(?:\s*,\s*[A-Z]+[0-9]+)*"
RULES = r"\[[\w\s,-]+\]"
MARKER = re.compile(
    r"\s*(?:"
    rf"noqa(?::\s*{CODES})?"
    rf"|(?:type|ty|pyright|mypy):\s*ignore(?:{RULES})?"
    r"|pragma:\s*no\s*(?:cover|branch)"
    r"|fmt:\s*(?:off|on|skip)"
    r"|isort:\s*(?:skip|skip_file|off|on)"
    r"|ruff:\s*(?:noqa|isort:\s*skip)(?::\s*" + CODES + r")?"
    r")\s*",
    re.IGNORECASE,
)
CODING = re.compile(r"#.*coding[:=]")
HOW_TO_FIX = {
    "comment": (
        "Delete the comment. Put the reason in the commit message, and a decision "
        "in docs/adr/staging/<slug>.md."
    ),
    "docstring": (
        "Delete the docstring. Text that Dagster or Pydantic shows goes in an explicit "
        "description= (asset, op, sensor, Field), never in a docstring."
    ),
    "unused marker": (
        "Delete the marker: ruff no longer reports that rule here. "
        f"`uvx ruff@{RUFF_VERSION} check --extend-select RUF100 --fix <file>` removes it."
    ),
}


def git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout


def added_lines(diff: str) -> dict[str, set[int]]:
    added: dict[str, set[int]] = {}
    path = None
    for line in diff.splitlines():
        if line.startswith("+++ "):
            path = line[6:] if line.startswith("+++ b/") else None
            continue
        match = HUNK.match(line)
        if match and path:
            start, count = int(match[1]), int(match[2] or 1)
            added.setdefault(path, set()).update(range(start, start + count))
    return {path: rows for path, rows in added.items() if rows}


def is_marker(text: str) -> bool:
    parts = text.split("#")[1:]
    return bool(parts) and all(MARKER.fullmatch(part) for part in parts)


def comments(src: str, rows: set[int]) -> list[int]:
    found = []
    for tok in tokenize.generate_tokens(io.StringIO(src).readline):
        if tok.type != tokenize.COMMENT or tok.start[0] not in rows:
            continue
        row = tok.start[0]
        if row == 1 and tok.string.startswith("#!"):
            continue
        if row <= 2 and CODING.match(tok.string):
            continue
        if not is_marker(tok.string):
            found.append(row)
    return found


def docstrings(src: str, rows: set[int]) -> list[int]:
    return sorted(
        node.lineno
        for node in ast.walk(ast.parse(src))
        if isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Constant)
        and isinstance(node.value.value, str)
        and rows.intersection(range(node.lineno, (node.end_lineno or node.lineno) + 1))
    )


def unused_markers(added: dict[str, set[int]]) -> list[tuple[str, int]]:
    cmd = [
        "uvx", f"ruff@{RUFF_VERSION}", "check", *sorted(added),
        "--extend-select", "RUF100", "--output-format", "json", "--exit-zero", "--no-cache",
    ]
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        sys.stderr.write(result.stdout + result.stderr)
        sys.exit(f"ruff did not finish (exit code {result.returncode})")
    found = []
    for diagnostic in json.loads(result.stdout):
        path = Path(diagnostic["filename"]).resolve().relative_to(ROOT).as_posix()
        row = diagnostic["location"]["row"]
        if diagnostic["code"] == "RUF100" and row in added.get(path, set()):
            found.append((path, row))
    return found


def violations(base: str) -> list[tuple[str, int, str]]:
    merge_base = git("merge-base", base, "HEAD").strip()
    diff = git("diff", "-U0", "--no-color", "--diff-filter=AMR", merge_base, "--", *PATHSPECS)
    added = added_lines(diff)
    found = []
    for path, rows in added.items():
        src = (ROOT / path).read_text()
        found += [(path, row, "comment") for row in comments(src, rows)]
        found += [(path, row, "docstring") for row in docstrings(src, rows)]
    if added:
        found += [(path, row, "unused marker") for path, row in unused_markers(added)]
    return sorted(found)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Fail when the lines a PR adds to src/ or tests/ carry a comment, a docstring or an unused lint marker."
    )
    parser.add_argument("--base", default="origin/dev", help="the branch the PR merges into")
    args = parser.parse_args()

    found = violations(args.base)
    if not found:
        print(f"No comment, docstring or unused marker in the lines added since {args.base}.")
        return 0

    print(f"The lines added since {args.base} carry {len(found)} comment(s), docstring(s) or unused marker(s):")
    for path, row, kind in found:
        print(f"  {path}:{row}  {kind}")
    print()
    for kind in sorted({kind for _, _, kind in found}):
        print(f"{kind}: {HOW_TO_FIX[kind]}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
