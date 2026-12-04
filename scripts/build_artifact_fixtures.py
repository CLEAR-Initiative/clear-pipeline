#!/usr/bin/env python
"""Build the committed test fixtures from a real artifact export.

The real artifacts are partner-derived and live in the private S3 store, not in
this repository (clear #1806). The test suite still needs *some* of the
taxonomy's shape — eleven test files name real node keys, and the loader
validates the declared counts against the nodes present — so the fixtures keep
a minimal subset of the keys, names and levels and replace the partner **prose**
with placeholders. The real taxonomy's absolute shape (22 / 97 / 576) is
asserted against the store, in `tests/test_artifacts_s3_live.py`.

What that means per artifact:

  taxonomy.json                     a 41-node SUBSET; prose -> placeholder
  node_output_schemas.json          cut to the nodes the taxonomy fixture keeps
  analysis_questions_first_level.json   question -> placeholder

Run it against a directory holding the real export:

    uv run python scripts/build_artifact_fixtures.py --from ~/clear-artifacts

Then review the diff: nothing in `tests/fixtures/artifacts/` should contain a
sentence. `tests/test_artifacts.py` enforces that — it reads the fixture files
directly and checks every field against the allowlists below.
"""

from __future__ import annotations

import argparse
import json
import re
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


#: The ONLY fields copied into a public fixture. An allowlist, not a denylist:
#: a future export that adds a rationale, notes or evaluation-question field
#: would otherwise be copied straight into a repository slated to go public,
#: and a test that checks `definition` and `question` would still pass.
#: `tests/test_artifacts.py` asserts a fixture row has no field outside these.
TAXONOMY_FIELDS: tuple[str, ...] = ("task", "level", "name", "l1", "l2", "l3")
QUESTION_FIELDS: tuple[str, ...] = ("pillar_type", "name")


#: The fixture keeps a SUBSET of the taxonomy, not all of it: 41 of 695 nodes.
#:
#: Why a subset rather than the whole thing: the names are the partner's
#: taxonomy, and clear-home ADR-0002 allows only a minimal generated copy in a
#: repository slated to go public. 41 names is minimal; 695 is the whole
#: hierarchy. The absolute shape of the real taxonomy (22 / 97 / 576) is
#: asserted in `tests/test_artifacts_s3_live.py`, against the store that holds
#: it — which is the only place that claim can be checked honestly anyway.
#:
#: Every line below earns its place, measured by rebuilding the fixture and
#: running the whole suite — not by reading the tests:
#:
#:   every L1          22 nodes. The tests name 18 of them by name, and
#:                     dropping the other four fails two more.
#:   L2_BRANCHES       every L2 child of the L1s listed. Three tests assert
#:                     that `Pillars 1D | Context` has exactly nine domains,
#:                     so that branch cannot be thinned to the named ones.
#:   L2_KEYS           the individual L2 nodes the tests name elsewhere.
#:   L3_BRANCHES       every L3 child of the L2s listed — one path complete
#:                     from task to L3, which the depth and parent walks need.
#:                     With no L3 at all, three tests fail. Six is enough; the
#:                     branch's other 12, and the rest of Casualties, are not.
#:
#: Keeping only the 22 nodes the tests name by hand fails eight of them, so
#: this is a floor, not a guess. A new test that names a node outside this set
#: fails on a missing key: add the key here and rebuild.
L2_BRANCHES: tuple[str, ...] = ("pillars_1d/context",)
L2_KEYS: tuple[str, ...] = (
    "pillars_1d/casualties/dead",
    "pillars_1d/displacement/intentions",
    "pillars_1d/displacement/push_factors",
    "pillars_2d/impact/drivers",
)
L3_BRANCHES: tuple[str, ...] = ("pillars_1d/casualties/dead",)


def _node_key(node: dict) -> str:
    """The node's slug path. Mirrors `taxonomy.node_key`, kept local so this
    script does not import the package it generates fixtures for."""
    parts = (node.get("task"), node.get("l1"), node.get("l2"), node.get("l3"))
    return "/".join(
        re.sub(r"[^a-z0-9]+", "_", str(p).strip().lower()).strip("_")
        for p in parts if p
    )


def _keep(node: dict) -> bool:
    """Is this node in the keep-set above? Level by level, because each level
    is kept for a different reason."""
    level, key = node.get("level"), _node_key(node)
    if level == 1:
        return True
    if level == 2:
        return key in L2_KEYS or any(
            key.startswith(branch + "/") for branch in L2_BRANCHES
        )
    return any(key.startswith(branch + "/") for branch in L3_BRANCHES)


def strip_taxonomy(doc: dict) -> dict:
    nodes = []
    for node in doc["nodes"]:
        if not _keep(node):
            continue
        kept = {k: node.get(k) for k in TAXONOMY_FIELDS}
        kept["definition"] = PLACEHOLDER_DEFINITION
        kept["question"] = _placeholder_question(node.get("name") or "node")
        nodes.append(kept)
    # Recounted, not copied: the loader validates `counts` against the nodes it
    # actually finds, so a declared 695 over a 41-node fixture would fail.
    return {
        "source": dict(FIXTURE_PROVENANCE),
        "hierarchy": doc.get("hierarchy"),
        "counts": {
            "tasks": len({n["task"] for n in nodes}),
            "l1": sum(1 for n in nodes if n["level"] == 1),
            "l2": sum(1 for n in nodes if n["level"] == 2),
            "l3": sum(1 for n in nodes if n["level"] == 3),
        },
        "nodes": nodes,
    }


def strip_registry(doc: dict, taxonomy_fixture: dict) -> dict:
    """The registry, cut to the nodes the taxonomy fixture keeps.

    It must cover exactly those nodes: `test_registry_keys_are_exactly_the_
    taxonomy_keys` checks both directions, and `entry_for` silently falls back
    to `Described` for a key it does not hold.
    """
    keys = {_node_key(n) for n in taxonomy_fixture["nodes"]}
    return {"nodes": {k: v for k, v in doc["nodes"].items() if k in keys}}


def strip_questions(doc: dict) -> dict:
    rows = []
    for row in doc["questions"]:
        # Allowlist, not `dict(row)`: see TAXONOMY_FIELDS above.
        kept = {k: row.get(k) for k in QUESTION_FIELDS}
        kept["question"] = _placeholder_question(row.get("name") or "question")
        rows.append(kept)
    return {
        "_generated": {**FIXTURE_PROVENANCE, "count": len(rows)},
        "questions": rows,
    }


#: Order matters: the registry is cut to whatever the taxonomy fixture kept.
BUILDERS = {
    "taxonomy.json": strip_taxonomy,
    "node_output_schemas.json": strip_registry,
    "analysis_questions_first_level.json": strip_questions,
}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--from", dest="src", required=True, type=Path,
                    help="directory holding the real artifact export")
    args = ap.parse_args()

    FIXTURES.mkdir(parents=True, exist_ok=True)
    built: dict[str, dict] = {}
    for name, builder in BUILDERS.items():
        src = args.src / name
        if not src.is_file():
            print(f"missing {src}", file=sys.stderr)
            return 1
        doc = json.loads(src.read_text(encoding="utf-8"))
        out = builder(doc, built["taxonomy.json"]) if name == "node_output_schemas.json" \
            else builder(doc)
        built[name] = out
        dest = FIXTURES / name
        dest.write_text(json.dumps(out, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"{dest.relative_to(REPO)}  ({dest.stat().st_size:,} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
