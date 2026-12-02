#!/usr/bin/env python
"""Upload the partner-derived artifacts to an environment's S3 artifact store.

These artifacts are not in the repository (clear #1806). Every environment needs
them under ``artifacts/`` in its own bucket before the code that reads them
deploys, or the first analysis run fails — dev and prod use *different* buckets
(``clear-dev-media`` / ``clear-prod-media``), so this runs once per environment.

    # check what would happen, no writes
    S3_BUCKET=clear-dev-media uv run python scripts/upload_artifacts.py \\
        --from ~/clear-artifacts --dry-run

    # upload
    S3_BUCKET=clear-dev-media uv run python scripts/upload_artifacts.py \\
        --from ~/clear-artifacts

Reads ``S3_ENDPOINT``, ``S3_REGION``, ``S3_ACCESS_KEY_ID``,
``S3_SECRET_ACCESS_KEY`` and ``S3_BUCKET`` — the same variables the pipeline
uses, so a working pipeline environment can run this unchanged.

It validates before it writes, because a malformed artifact in the store breaks
the pipeline at a distance and the error surfaces as a failed analysis run
rather than as a bad upload:

- every artifact in :data:`clear_pipeline.artifacts.ARTIFACT_NAMES` is present
  and parses as JSON, and every file in
  :data:`clear_pipeline.artifacts.REFERENCE_NAMES` is present — those are
  reference material the pipeline never loads (the indicator lists cited by
  ADR-0009), uploaded so that untracking them does not lose them;
- the taxonomy's declared ``counts`` match the nodes it actually carries, and
  every node has a definition and an analytical question — the same checks the
  loader makes, run here so a bad regeneration is caught before it ships;
- the taxonomy and the question set each carry a provenance block naming the
  owner and how to regenerate. The fixtures keep that block's shape, but only
  the real artifact can carry the real values, so this is the gate for it.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from dotenv import load_dotenv  # noqa: E402

from clear_pipeline.artifacts import (  # noqa: E402
    ARTIFACT_NAMES,
    REFERENCE_NAMES,
    s3_key,
)

# Same as the defs/ modules: the S3 credentials live in `.env` locally. It does
# not override what is already set, so `S3_BUCKET=clear-prod-media ...` on the
# command line still wins over the dev bucket in the file — which is how one
# checkout uploads to both environments.
load_dotenv(dotenv_path=REPO / ".env")

# artifact name -> (provenance key, required fields)
PROVENANCE: dict[str, tuple[str, tuple[str, ...]]] = {
    "taxonomy.json": ("source", ("what", "owner", "regenerate")),
    "analysis_questions_first_level.json": ("_generated", ("what", "owner", "regenerate")),
}


def _check_provenance(name: str, doc: dict) -> list[str]:
    spec = PROVENANCE.get(name)
    if spec is None:
        return []
    key, fields = spec
    block = doc.get(key)
    if not isinstance(block, dict):
        return [f"{name}: missing a {key!r} provenance block"]
    return [
        f"{name}: {key}.{f} is missing or empty"
        for f in fields
        if not str(block.get(f) or "").strip()
    ]


def _check_taxonomy(doc: dict) -> list[str]:
    problems: list[str] = []
    nodes = doc.get("nodes")
    if not isinstance(nodes, list) or not nodes:
        return ["taxonomy.json: no 'nodes' list"]
    counts = doc.get("counts") or {}
    by_level = {lvl: sum(1 for n in nodes if n.get("level") == lvl) for lvl in (1, 2, 3)}
    for lvl, field in ((1, "l1"), (2, "l2"), (3, "l3")):
        declared = counts.get(field)
        if declared is not None and declared != by_level[lvl]:
            problems.append(
                f"taxonomy.json: counts.{field}={declared} but {by_level[lvl]} nodes at level {lvl}"
            )
    tasks = {n.get("task") for n in nodes}
    if counts.get("tasks") is not None and len(tasks) != counts["tasks"]:
        problems.append(
            f"taxonomy.json: counts.tasks={counts['tasks']} but {len(tasks)} distinct tasks"
        )
    thin = [n.get("name") for n in nodes
            if not str(n.get("question") or "").strip() or not str(n.get("definition") or "").strip()]
    if thin:
        problems.append(
            f"taxonomy.json: {len(thin)} node(s) without a definition or question, e.g. {thin[:3]}"
        )
    return problems


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--from", dest="src", required=True, type=Path,
                    help="directory holding the real artifact export")
    ap.add_argument("--dry-run", action="store_true",
                    help="validate and report, write nothing")
    args = ap.parse_args()

    bucket = os.environ.get("S3_BUCKET")
    if not bucket:
        print("S3_BUCKET is not set — refusing to guess an environment", file=sys.stderr)
        return 2

    payloads: dict[str, bytes] = {}
    problems: list[str] = []
    for name in (*ARTIFACT_NAMES, *REFERENCE_NAMES):
        path = args.src / name
        if not path.is_file():
            problems.append(f"{name}: not found at {path}")
            continue
        raw = path.read_bytes()
        payloads[name] = raw
        if name in REFERENCE_NAMES:
            # Never parsed by the pipeline, so there is nothing to validate
            # beyond it being present and non-empty.
            if not raw.strip():
                problems.append(f"{name}: empty")
            continue
        try:
            doc = json.loads(raw)
        except json.JSONDecodeError as exc:
            problems.append(f"{name}: not valid JSON ({exc})")
            continue
        problems += _check_provenance(name, doc)
        if name == "taxonomy.json":
            problems += _check_taxonomy(doc)

    if problems:
        print("refusing to upload:", file=sys.stderr)
        for p in problems:
            print(f"  - {p}", file=sys.stderr)
        return 1

    print(f"bucket: {bucket}")
    for name, raw in payloads.items():
        kind = "reference" if name in REFERENCE_NAMES else "loaded"
        print(f"  {'would upload' if args.dry_run else 'uploading'} "
              f"{name} ({len(raw):,} bytes, {kind}) -> s3://{bucket}/{s3_key(name)}")
    if args.dry_run:
        print("dry run — nothing written")
        return 0

    from clear_pipeline.providers.s3 import s3_client

    client = s3_client()
    for name, raw in payloads.items():
        content_type = "text/csv" if name.endswith(".csv") else "application/json"
        client.put_object(
            Bucket=bucket, Key=s3_key(name), Body=raw, ContentType=content_type,
        )
    print(f"uploaded {len(payloads)} file(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
