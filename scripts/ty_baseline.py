"""Fail when ty reports a type diagnostic that is not in the baseline.

clear-pipeline had 861 ty diagnostics when ty was added to CI (clear #1760).
They are recorded in `ty-baseline.json` as a count per file and rule, so the
check is green today and red on any new diagnostic. Line numbers are not part
of the key, so moving code does not break the check.

Usage:

    uv run --frozen python scripts/ty_baseline.py          # check (CI)
    uv run --frozen python scripts/ty_baseline.py --update # rewrite the baseline

Run `--update` after you fix diagnostics, so the counts go down and stay down.
Do not run it to accept a new diagnostic: fix the code instead.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

# Keep in step with the ty step in .github/workflows/check.yml.
TY_VERSION = "0.0.79"
TY_COMMAND = [
    "uvx",
    f"ty@{TY_VERSION}",
    "check",
    "src",
    "tests",
    "--output-format",
    "concise",
    "--exit-zero",
]
BASELINE = Path(__file__).resolve().parent.parent / "ty-baseline.json"

# src/x.py:12:5: error[invalid-argument-type] message
DIAGNOSTIC = re.compile(r"^(?P<file>[^:\s][^:]*):\d+:\d+: (?P<severity>\w+)\[(?P<rule>[\w-]+)\]")
SUMMARY = re.compile(r"^(Found \d+ diagnostics?|All checks passed!)$")


def run_ty() -> Counter[str]:
    result = subprocess.run(TY_COMMAND, capture_output=True, text=True, check=False)
    lines = result.stdout.splitlines()
    if result.returncode != 0 or not any(SUMMARY.match(line) for line in lines):
        # A crash or a config error must not read as "no diagnostics".
        sys.stderr.write(result.stdout + result.stderr)
        sys.exit(f"ty did not finish (exit code {result.returncode})")
    counts: Counter[str] = Counter()
    for line in lines:
        match = DIAGNOSTIC.match(line)
        if match:
            counts[f"{match['file']} {match['severity']}[{match['rule']}]"] += 1
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--update", action="store_true", help="rewrite the baseline")
    args = parser.parse_args()

    current = run_ty()

    if args.update:
        BASELINE.write_text(json.dumps(dict(sorted(current.items())), indent=2) + "\n")
        print(f"Wrote {sum(current.values())} diagnostics to {BASELINE.name}")
        return 0

    baseline: dict[str, int] = json.loads(BASELINE.read_text())
    new = {key: n - baseline.get(key, 0) for key, n in current.items() if n > baseline.get(key, 0)}
    fixed = sum(n - current.get(key, 0) for key, n in baseline.items() if n > current.get(key, 0))

    if new:
        print("New ty diagnostics (not in ty-baseline.json):")
        for key, n in sorted(new.items()):
            print(f"  +{n}  {key}")
        print(f"\nSee them all with: {' '.join(TY_COMMAND[:-1])}")
        print("Fix the code. Do not add `# type: ignore`.")
        return 1

    print(f"ty: {sum(current.values())} diagnostics, none new.")
    if fixed:
        print(f"{fixed} baseline diagnostics are fixed. Run with --update to lower the baseline.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
