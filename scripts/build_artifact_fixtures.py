#!/usr/bin/env python
"""Build the committed test fixtures from a real artifact export.

The real artifacts are partner-derived and live in the private S3 store, not in
this repository (clear #1806). The test suite still needs the taxonomy's
*shape* — ten test files name real node keys, and the loader validates the
declared counts (22 / 97 / 576) — so the fixtures keep every key, name and
level and replace the partner **prose** with placeholders.

What that means per artifact:

  taxonomy.json                     definition + question -> placeholder
  analysis_questions_first_level.json   question -> placeholder
  node_output_schemas.json          copied as-is (node slugs + archetype, no prose)

Run it against a directory holding the real export:

    uv run python scripts/build_artifact_fixtures.py --from ~/clear-artifacts

Then review the diff: nothing in `tests/fixtures/artifacts/` should contain a
sentence. `tests/test_artifact_fixtures.py` enforces that.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
FIXTURES = REPO / "tests" / "fixtures" / "artifacts"

PLACEHOLDER_DEFINITION = "<fixture definition>"

# The real artifacts carry a provenance block — `source` on the taxonomy,
# `_generated` on the questions — naming the framework owner and how to refresh
# the copy. The fixture keeps the SHAPE so tests can assert it, with neutral
# values: this repository is slated to go public, and a named individual
# attached to partner material should not go with it.
FIXTURE_PROVENANCE = {
    "what": "Fixture copy — structure only, prose removed.",
    "owner": "see the real artifact in the S3 store",
    "regenerate": "uv run python scripts/build_artifact_fixtures.py --from <export dir>",
}


def _placeholder_question(label: str) -> str:
    """Deterministic, obviously-not-real, and unique per node so a test that
    needs to tell two questions apart still can."""
    return f"<fixture question for {label}>"


def strip_taxonomy(doc: dict) -> dict:
    nodes = []
    for node in doc["nodes"]:
        kept = {k: node.get(k) for k in ("task", "level", "name", "l1", "l2", "l3")}
        kept["definition"] = PLACEHOLDER_DEFINITION
        kept["question"] = _placeholder_question(node.get("name") or "node")
        nodes.append(kept)
    return {
        "source": dict(FIXTURE_PROVENANCE),
        "hierarchy": doc.get("hierarchy"),
        "counts": doc.get("counts"),
        "nodes": nodes,
    }


def strip_questions(doc: dict) -> dict:
    rows = []
    for row in doc["questions"]:
        kept = dict(row)
        kept["question"] = _placeholder_question(row.get("name") or "question")
        rows.append(kept)
    return {
        "_generated": {**FIXTURE_PROVENANCE, "count": len(rows)},
        "questions": rows,
    }


BUILDERS = {
    "taxonomy.json": strip_taxonomy,
    "analysis_questions_first_level.json": strip_questions,
    "node_output_schemas.json": None,  # slugs + archetype only; copied verbatim
}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--from", dest="src", required=True, type=Path,
                    help="directory holding the real artifact export")
    args = ap.parse_args()

    FIXTURES.mkdir(parents=True, exist_ok=True)
    for name, builder in BUILDERS.items():
        src = args.src / name
        if not src.is_file():
            print(f"missing {src}", file=sys.stderr)
            return 1
        doc = json.loads(src.read_text(encoding="utf-8"))
        out = doc if builder is None else builder(doc)
        dest = FIXTURES / name
        dest.write_text(json.dumps(out, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"{dest.relative_to(REPO)}  ({dest.stat().st_size:,} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
