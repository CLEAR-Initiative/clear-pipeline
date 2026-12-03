#!/usr/bin/env python
"""Sync the analysis taxonomy from Notion into the ``taxonomy.json`` artifact.

Notion is the source of truth (clear #1855). This fetches both taxonomy
databases, builds a candidate ``taxonomy.json``, and classifies the difference
against the live artifact in S3.

It **never uploads**. It writes the candidate next to the identity sidecar and
prints the upload command, so a human reviews the diff and runs the upload —
the artifact drives every analyst prompt, so a half-edited Notion state must
not reach an environment unseen.

    # review what a sync would change (reads S3 and Notion, writes nothing)
    uv run python scripts/sync_taxonomy_from_notion.py

    # write the candidate for upload
    uv run python scripts/sync_taxonomy_from_notion.py --out ~/clear-artifacts

Needs ``NOTION_TOKEN`` (an internal integration with both databases shared to
it) and the ``S3_*`` variables, from ``.env`` or the environment.

Exit codes: 0 no changes or only reviewable ones, 2 a key move (a rename
re-keys stored analysis in clear-api), 1 an error.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from botocore.exceptions import ClientError
from dotenv import dotenv_values, load_dotenv

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

# Loaded before the imports below read the environment. `override=False` so a
# variable already exported on the command line wins over .env.
load_dotenv(REPO / ".env", override=False)

from clear_pipeline import artifacts  # noqa: E402
from clear_pipeline.defs.analysis import taxonomy_sync as tsync  # noqa: E402
from clear_pipeline.providers import notion  # noqa: E402
from clear_pipeline.providers.s3 import s3_client  # noqa: E402

ARTIFACT_KEY = "artifacts/taxonomy.json"
IDENTITY_NAME = artifacts.IDENTITY_SIDECAR
IDENTITY_KEY = artifacts.s3_key(IDENTITY_NAME)

#: Written into the artifact's provenance block. Notion is canonical now, so
#: this replaces the "ask the framework owner" instruction — but it keeps the
#: clear #1806 prohibition, which is about never regenerating from a
#: spreadsheet committed to a repository (clear-home ADR-0002).
SOURCE = {
    "what": "Humanitarian analysis taxonomy, Task -> L1 -> L2 -> L3.",
    "owner": (
        "Edited in Notion by the framework owner (Selim Fekih) and NRC staff; "
        "Notion is the source of truth and this file is a generated copy of it."
    ),
    "regenerate": (
        "Run scripts/sync_taxonomy_from_notion.py, review the diff it reports, "
        "then upload with scripts/upload_artifacts.py. Do NOT regenerate from a "
        "partner spreadsheet committed to a repository (clear-home ADR-0002, "
        "clear #1806)."
    ),
    "source_l1_l2": f"https://app.notion.com/p/{tsync.L1_L2_DATABASE}",
    "source_l3": f"https://app.notion.com/p/{tsync.L3_DATABASE}",
    "history": (
        "Generated from the partner workbook added in 21b2f3c, which was removed "
        "from this repository and its history by clear #1806; the taxonomy then "
        "moved to Notion (clear #1855)."
    ),
}


def _write_json(path: Path, doc: dict) -> None:
    path.write_text(
        json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def _read_s3_json(s3, bucket: str, key: str, *, required: bool) -> dict | None:
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as exc:
        code = (exc.response.get("Error") or {}).get("Code")
        if code in ("NoSuchKey", "404") and not required:
            return None
        if code in ("NoSuchKey", "404"):
            raise SystemExit(
                f"s3://{bucket}/{key} does not exist — upload the artifacts first "
                f"(scripts/upload_artifacts.py)"
            ) from exc
        if code == "NoSuchBucket":
            raise SystemExit(
                f"the bucket {bucket!r} does not exist at this endpoint — check "
                f"`echo $S3_BUCKET` in your shell, since an exported value "
                f"overrides .env. The taxonomy artifacts live in "
                f"clear-dev-media and clear-prod-media."
            ) from exc
        raise
    return json.loads(body)


def _print_diff(diff: tsync.Diff, *, verbose: bool) -> None:
    print(f"\n{diff.summary()}\n")

    if diff.renamed:
        print("KEY MOVES — these re-key analysis already stored in clear-api:")
        for old, new in diff.renamed:
            print(f"  {old}\n    -> {new}")
        print()

    for label, keys in (("added", diff.added), ("removed", diff.removed)):
        if keys:
            print(f"{label} ({len(keys)}):")
            for key in keys[: None if verbose else 20]:
                print(f"  {key}")
            if not verbose and len(keys) > 20:
                print(f"  … {len(keys) - 20} more (--verbose to list)")
            print()

    if diff.changed:
        print(f"content changed ({len(diff.changed)}):")
        for change in diff.changed[: None if verbose else 10]:
            print(f"  {change.key} [{change.kind}]")
            print(f"    before: {change.before[:160]!r}")
            print(f"    after : {change.after[:160]!r}")
        if not verbose and len(diff.changed) > 10:
            print(f"  … {len(diff.changed) - 10} more (--verbose to list)")
        print()

    if diff.line_breaks_lost:
        print(
            f"LINE BREAKS LOST ({len(diff.line_breaks_lost)}) — same words, but a "
            "list collapsed into one paragraph. Notion holds these with no "
            "newlines, so fix them in Notion; syncing as-is keeps the flattened "
            "text:"
        )
        for change in diff.line_breaks_lost:
            print(f"  {change.key} [{change.kind}]")
        print()

    if diff.whitespace_only:
        print(
            f"whitespace only ({len(diff.whitespace_only)}) — no change in meaning, "
            "from double spaces collapsed on the Notion import:"
        )
        for change in diff.whitespace_only[: None if verbose else 5]:
            print(f"  {change.key} [{change.kind}]")
        if not verbose and len(diff.whitespace_only) > 5:
            print(f"  … {len(diff.whitespace_only) - 5} more (--verbose to list)")
        print()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", help="directory to write the candidate artifact into")
    parser.add_argument("--verbose", action="store_true", help="list every change")
    parser.add_argument(
        "--allow-key-moves", action="store_true",
        help="write the candidate even though nodes were renamed (you must then "
             "migrate the affected clear-api rows)",
    )
    parser.add_argument(
        "--allow-line-break-loss", action="store_true",
        help="write the candidate even though definitions would lose their line "
             "breaks (prefer restoring them in Notion)",
    )
    args = parser.parse_args()

    bucket = os.environ.get("S3_BUCKET")
    if not bucket:
        raise SystemExit(
            "S3_BUCKET is not set — put it in .env or pass it on the command line"
        )
    # `load_dotenv(override=False)` lets an exported variable win, which is what
    # `S3_BUCKET=clear-prod-media script.py` needs — but a stale export left in
    # a shell would otherwise silently diff against the wrong environment.
    from_env_file = dotenv_values(REPO / ".env").get("S3_BUCKET")
    if from_env_file and bucket != from_env_file:
        print(f"note    : S3_BUCKET={bucket!r} comes from the environment and "
              f"overrides .env's {from_env_file!r}")

    print(f"notion  : {tsync.L1_L2_DATABASE} (L1+L2), {tsync.L3_DATABASE} (L3)")
    l1_l2_rows = notion.query_database(tsync.L1_L2_DATABASE)
    l3_rows = notion.query_database(tsync.L3_DATABASE)
    print(f"          {len(l1_l2_rows)} L1+L2 rows, {len(l3_rows)} L3 rows")

    nodes = tsync.nodes_from_l1_l2(l1_l2_rows) + tsync.nodes_from_l3(l3_rows)
    candidate = tsync.build_document(l1_l2_rows, l3_rows, source=SOURCE)
    counts = candidate["counts"]
    print(f"built   : {len(candidate['nodes'])} nodes {counts}")

    s3 = s3_client()
    print(f"s3      : s3://{bucket}/{ARTIFACT_KEY}")
    current = _read_s3_json(s3, bucket, ARTIFACT_KEY, required=True)
    identity = _read_s3_json(s3, bucket, IDENTITY_KEY, required=False)
    if identity is None:
        print(
            "          no identity sidecar yet — a rename this run would read as "
            "one node added and one removed"
        )

    diff = tsync.classify(current, nodes, identity)
    _print_diff(diff, verbose=args.verbose)

    # Written before the early returns below, and whether or not the content
    # changed. The sidecar is what tells a rename from an add-and-remove, and
    # it can only be built from a run that agrees with the store — so a run
    # that finds no changes is exactly when the baseline is cheapest to
    # capture, and refusing to write it then leaves the NEXT rename
    # undetectable. It is not the artifact, so it is safe to write alone.
    wanted_identity = tsync.identity_map(nodes)
    if args.out and identity != wanted_identity:
        out_dir = Path(os.path.expanduser(args.out))
        out_dir.mkdir(parents=True, exist_ok=True)
        _write_json(out_dir / IDENTITY_NAME, wanted_identity)
        print(
            f"wrote   : {out_dir / IDENTITY_NAME}\n"
            f"          {'no sidecar in S3 yet' if identity is None else 'the stored sidecar is stale'}"
            f" — upload it with the artifacts, or the next rename reads as one\n"
            f"          node added and one removed"
        )

    if diff.is_empty:
        print("S3 already matches Notion; nothing else to do.")
        return 0

    if diff.has_key_moves and not args.allow_key_moves:
        print(
            "Refusing to write a candidate: the key moves above would orphan "
            "analysis stored under the old keys in clear-api.\n"
            "Re-run with --allow-key-moves once that migration is planned."
        )
        return 2

    if diff.line_breaks_lost and not args.allow_line_break_loss:
        lost = sum(c.before.count("\n") for c in diff.line_breaks_lost)
        print(
            f"Refusing to write a candidate: {len(diff.line_breaks_lost)} "
            f"definition(s) would lose {lost} line break(s), flattening lists "
            "into run-on paragraphs in prose that becomes an analyst prompt.\n"
            "These breaks were dropped when the taxonomy was imported into "
            "Notion, so restore them there and re-run.\n"
            "Re-run with --allow-line-break-loss to accept the flattened text."
        )
        return 2

    if not args.out:
        print("Review-only run (no --out); nothing written.")
        return 0

    out_dir = Path(os.path.expanduser(args.out))
    out_dir.mkdir(parents=True, exist_ok=True)
    artifact_path = out_dir / "taxonomy.json"
    _write_json(artifact_path, candidate)
    print(f"wrote   : {artifact_path}")
    print(
        "\nNext — regenerate the derived artifacts, then upload (nothing is "
        "uploaded by this script):\n"
        # CLEAR_ARTIFACTS_DIR, not --out: build_node_schemas.py READS the
        # taxonomy through `get_taxonomy()`, so --out alone would classify the
        # candidate's nodes against whatever taxonomy the environment resolves
        # — the old one in S3 — and a new or renamed node would get no schema
        # entry. It also writes there, so one variable covers both.
        f"  CLEAR_ARTIFACTS_DIR={out_dir} uv run python scripts/build_node_schemas.py\n"
        f"  S3_BUCKET={bucket} uv run python scripts/upload_artifacts.py --from {out_dir}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
