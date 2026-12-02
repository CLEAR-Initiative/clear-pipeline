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
BASELINE = ROOT / "scripts" / "comment_baseline.json"
STANDARDS = "CODING_STANDARDS.md"
PRAGMA = re.compile(
    r"#\s*(?:"
    r"noqa(?::\s*[A-Z]+[0-9]+(?:\s*,\s*[A-Z]+[0-9]+)*)?"
    r"|type:\s*ignore(?:\[[\w\-, ]+\])?"
    r"|pyright:\s*ignore(?:\[[\w\-, ]+\])?"
    r"|pragma:\s*no\s*(?:cover|branch)"
    r"|fmt:\s*(?:off|on|skip)"
    r"|-\*-\s*coding:\s*[\w\-]+\s*-\*-"
    r")"
)
DOCSTRING_OWNERS = (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)


def _comments(source: str) -> list[tokenize.TokenInfo]:
    tokens = tokenize.generate_tokens(io.StringIO(source).readline)
    return [t for t in tokens if t.type == tokenize.COMMENT and not (t.start == (1, 0) and t.string.startswith("#!"))]


def _non_pragma(comment: str) -> bool:
    match = PRAGMA.match(comment)
    return match is None or comment[match.end():].strip() != ""


def _docstrings(tree: ast.AST) -> list[ast.Expr]:
    nodes = [n for n in ast.walk(tree) if isinstance(n, DOCSTRING_OWNERS)]
    return [
        n.body[0] for n in nodes
        if n.body and isinstance(n.body[0], ast.Expr)
        and isinstance(n.body[0].value, ast.Constant) and isinstance(n.body[0].value.value, str)
    ]


def count(source: str) -> int:
    return sum(_non_pragma(t.string) for t in _comments(source)) + len(_docstrings(ast.parse(source)))


def strip(source: str) -> str:
    lines = source.splitlines(keepends=True)
    drop: set[int] = set()
    replace: dict[int, str] = {}
    tree = ast.parse(source)
    owners = {id(n.body[0]): n for n in ast.walk(tree) if isinstance(n, DOCSTRING_OWNERS) and n.body}
    for doc in _docstrings(tree):
        start, end = doc.lineno - 1, doc.end_lineno - 1
        if lines[start][: doc.col_offset].strip() or lines[end][doc.end_col_offset:].strip():
            raise ValueError(f"line {doc.lineno}: docstring shares a line with code; remove it by hand")
        drop.update(range(start, end + 1))
        if len(owners[id(doc)].body) == 1 and not isinstance(owners[id(doc)], ast.Module):
            replace[start] = " " * doc.col_offset + "pass\n"
    for tok in _comments(source):
        row, col = tok.start[0] - 1, tok.start[1]
        if not _non_pragma(tok.string):
            continue
        match = PRAGMA.match(tok.string)
        if match is not None:
            kept = tok.string[: match.end()]
            replace[row] = lines[row][:col] + kept + lines[row][tok.end[1]:]
        elif lines[row][:col].strip():
            replace[row] = lines[row][:col].rstrip() + lines[row][tok.end[1]:]
        else:
            drop.add(row)
    out: list[str] = []
    for i, line in enumerate(lines):
        if i in replace:
            out.append(replace[i])
        elif i not in drop:
            out.append(line)
    text = "".join(out).lstrip("\n")
    return re.sub(r"\n{4,}", "\n\n\n", text)


def _tracked_python() -> list[str]:
    listed = subprocess.run(["git", "ls-files", "*.py"], cwd=ROOT, capture_output=True, text=True, check=True)
    return sorted(listed.stdout.split())


def _counts() -> dict[str, int]:
    counts = {f: count((ROOT / f).read_text()) for f in _tracked_python()}
    return {f: n for f, n in counts.items() if n}


def check() -> int:
    baseline = json.loads(BASELINE.read_text())
    counts = _counts()
    over = {f: (n, baseline.get(f, 0)) for f, n in counts.items() if n > baseline.get(f, 0)}
    under = {f: (counts.get(f, 0), n) for f, n in baseline.items() if counts.get(f, 0) < n}
    for f, (n, allowed) in sorted(over.items()):
        print(f"{f}: {n} comments or docstrings, baseline allows {allowed}. See {STANDARDS}.")
    for f, (n, allowed) in sorted(under.items()):
        print(f"{f}: down to {n} from {allowed}. Lock it in: python scripts/check_comments.py --update")
    return 1 if over or under else 0


def main() -> int:
    parser = argparse.ArgumentParser(prog="check_comments")
    parser.add_argument("--update", action="store_true", help="rewrite the baseline from the current counts")
    parser.add_argument("--strip", nargs="+", metavar="PATH", help="delete every comment and docstring in PATH")
    args = parser.parse_args()
    if args.strip:
        for path in map(Path, args.strip):
            path.write_text(strip(path.read_text()))
        return 0
    if args.update:
        BASELINE.write_text(json.dumps(_counts(), indent=0, sort_keys=True) + "\n")
        return 0
    return check()


if __name__ == "__main__":
    sys.exit(main())
