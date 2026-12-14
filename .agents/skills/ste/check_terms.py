#!/usr/bin/env python3
"""Flag words to avoid and long sentences in a Markdown draft.

Usage: check_terms.py <draft.md | -> [--repo DIR] [--terms FILE] [--max-words N]

The terms file is any Markdown file with tables that have a "Term" and an
"Avoid" column. Without --terms, it comes from the "**Terms file**" line in
<repo>/docs/agents/domain.md: a path in the repo, or <owner>/<repo>:<path>.

Exit code: 0 = nothing to check, 1 = results to decide on, 2 = it could not run.
"""
import argparse
import re
import subprocess
import sys
from pathlib import Path

POINTER = re.compile(r"\*\*Terms file\*\*:?\s*`([^`]+)`")
FENCED = re.compile(r"^\s*(`{3,}|~{3,}).*?^\s*\1", re.M | re.S)
REMOTE = re.compile(r"^([\w.-]+/[\w.-]+):(.+)$")
ABBREVIATION = re.compile(r"\b(e\.g|i\.e|etc|vs|approx|no|fig)\.", re.I)


class CannotRun(Exception):
    pass


def cells(line):
    parts = re.split(r"(?<!\\)\|", line.strip().strip("|"))
    return [part.strip().replace("\\|", "|") for part in parts]


def is_divider(line):
    return bool(re.fullmatch(r"\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*", line)) and "|" in line


def parse_terms(text):
    """Return [(avoid word, term, note)] from each table with Term and Avoid columns."""
    found, header = [], None
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if not line.lstrip().startswith("|"):
            header = None
        elif i + 1 < len(lines) and is_divider(lines[i + 1]):
            names = [c.strip("* ").lower() for c in cells(line)]
            header = (names.index("term"), names.index("avoid")) if {"term", "avoid"} <= set(names) else None
        elif header and not is_divider(line):
            row = cells(line)
            if len(row) <= max(header):
                continue
            term = row[header[0]].strip("* ")
            for part in re.split(r",(?![^()]*\))", row[header[1]]):
                note = " ".join(re.findall(r"\(([^)]*)\)", part))
                word = re.sub(r"\([^)]*\)", "", part).strip(" `*\"")
                if re.search(r"\w", word):
                    found.append((word, term, note))
    return found


def blocks(text):
    """Return [(line number, prose)]: one per paragraph, list item, heading or table cell."""
    out, start, buffer, fence = [], None, [], None

    def flush():
        nonlocal start, buffer
        if buffer:
            out.append((start, " ".join(buffer)))
        start, buffer = None, []

    text = re.sub(r"<!--.*?-->", lambda m: "\n" * m.group().count("\n"), text, flags=re.S)
    for number, line in enumerate(text.splitlines(), 1):
        stripped = re.sub(r"^\s*(>\s?)+", "", line).strip()
        mark = re.match(r"(`{3,}|~{3,})", stripped)
        if fence:
            if mark and mark.group(1).startswith(fence) and not stripped.strip(fence[0]):
                fence = None
            continue
        if mark:
            flush()
            fence = mark.group(1)
        elif not stripped:
            flush()
        elif stripped.startswith("|"):
            flush()
            if not is_divider(stripped):
                out.extend((number, cell) for cell in cells(stripped) if cell)
        elif stripped.startswith("#"):
            flush()
            out.append((number, stripped.lstrip("# ")))
        else:
            item = re.match(r"([-*+]|\d+[.)])\s+(\[[ xX]\]\s*)?", stripped)
            if item:
                flush()
                stripped = stripped[item.end():]
            if stripped:
                start = start or number
                buffer.append(stripped)
    flush()
    return out


def prose(text):
    """Drop markup. Inline code and a bare URL each become one neutral word."""
    text = re.sub(r"!?\[([^\]]*)\]\([^)\s]*(?:\s+\"[^\"]*\")?\)", r"\1", text)
    text = re.sub(r"`[^`]+`", "CODE", text)
    text = re.sub(r"<?https?://[^\s>)]+[^\s>).,;:]>?", "URL", text)
    return re.sub(r"[*_]{1,3}(?=\S)|(?<=\S)[*_]{1,3}", "", text)


def sentences(text):
    text = ABBREVIATION.sub(lambda m: m.group().replace(".", ""), text)
    return [s for s in re.split(r"(?<=[.!?])[\"')\]]*\s+", text) if s.strip()]


def word_count(sentence):
    return len([w for w in sentence.split() if re.search(r"\w", w)])


def check(text, terms, max_words=25):
    words, long = {}, []
    for number, raw in blocks(text):
        clean = prose(raw)
        for avoid, term, note in terms:
            pattern = r"(?<![\w-])" + re.escape(avoid) + r"(?:s|es)?(?![\w-])"
            if re.search(pattern, clean, re.I):
                words.setdefault((avoid, term, note), []).append(number)
        for sentence in sentences(clean):
            count = word_count(sentence)
            if count > max_words:
                long.append((number, count, sentence))
    return words, long


def load_terms(repo, explicit):
    """Return (source, text), or (None, None) when the repo names no terms file."""
    if explicit:
        target = explicit
    else:
        pointer = Path(repo) / "docs/agents/domain.md"
        # A fenced pointer is an example, such as the one in the setup template.
        match = POINTER.search(FENCED.sub("", pointer.read_text(encoding="utf-8"))) if pointer.is_file() else None
        if not match:
            return None, None
        target = match.group(1)
    path = Path(target) if explicit else Path(repo) / target
    if path.is_file():
        return target, path.read_text(encoding="utf-8")
    remote = REMOTE.match(target)
    if not remote:
        raise CannotRun(f"terms file not found: {target}")
    call = ["gh", "api", f"repos/{remote.group(1)}/contents/{remote.group(2)}",
            "-H", "Accept: application/vnd.github.raw"]
    try:
        done = subprocess.run(call, capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise CannotRun(f"cannot read {target}: {error}")
    if done.returncode:
        raise CannotRun(f"cannot read {target}: {done.stderr.strip()}")
    return target, done.stdout


def main(argv=None):
    parser = argparse.ArgumentParser(description="Flag words to avoid and long sentences.")
    parser.add_argument("draft", help="Markdown file, or - for standard input")
    parser.add_argument("--repo", default=".", help="repo root (default: this folder)")
    parser.add_argument("--terms", help="terms file: a path, or <owner>/<repo>:<path>")
    parser.add_argument("--max-words", type=int, default=25)
    args = parser.parse_args(argv)
    try:
        text = sys.stdin.read() if args.draft == "-" else Path(args.draft).read_text(encoding="utf-8")
        source, terms_text = load_terms(args.repo, args.terms)
        terms = parse_terms(terms_text) if source else []
        if source and not terms:
            raise CannotRun(f"no table with Term and Avoid columns in {source}")
    except (CannotRun, OSError) as error:
        print(f"check-terms could not run: {error}", file=sys.stderr)
        return 2

    words, long = check(text, terms, args.max_words)
    print(f"Terms file: {source or 'none named in docs/agents/domain.md, so only sentence length was checked'}")
    for (avoid, term, note), numbers in words.items():
        lines = ", ".join(str(n) for n in sorted(set(numbers)))
        print(f'WORD  line {lines}: "{avoid}" -> use "{term}"' + (f" ({note})" if note else ""))
    for number, count, sentence in long:
        print(f"LONG  line {number}: {count} words: {sentence[:90]}{'…' if len(sentence) > 90 else ''}")
    print(f"{len(words)} words to check, {len(long)} long sentences")
    return 1 if words or long else 0


if __name__ == "__main__":
    sys.exit(main())
