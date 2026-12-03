#!/usr/bin/env python
"""One-off repair: put the lost line breaks back into Notion's definitions.

The import that created the Notion taxonomy dropped **every newline** in the
definitions — 566 of them across 40 Level-2 nodes — flattening enumerated lists
into run-on paragraphs. The wording survived intact, and the breaks are still
in the ``taxonomy.json`` artifact in S3, so this copies them back (clear #1855).

Notion is the source of truth, so this writes **to** Notion. It is deliberately
a separate one-off script and not part of ``providers/notion.py``, which stays
read-only: nothing in the pipeline may edit the source of truth.

Safety, in order:

- A node is a candidate only when the artifact and Notion agree **word for
  word** (equal after collapsing whitespace) and only the artifact has
  newlines. Anything genuinely reworded in Notion is left alone and reported,
  so a real edit is never overwritten by the older artifact text.
- That check is repeated **immediately before each write**, against a fresh
  read of that page. The candidate list comes from one pass over the database
  and the writes then take minutes, so a page edited in Notion in between
  would otherwise be overwritten and reported as repaired. Notion offers no
  conditional write, so this narrows the window to a single request.
- ``--dry-run`` (the default) writes nothing.
- After each write it re-reads the page and checks the stored value equals the
  artifact's exactly, so a silent truncation cannot pass as success.

    uv run python scripts/restore_taxonomy_line_breaks.py              # review
    uv run python scripts/restore_taxonomy_line_breaks.py --apply      # write

Needs ``NOTION_TOKEN`` (the integration must have *edit* access, not just read)
and the ``S3_*`` variables.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import httpx
from botocore.exceptions import ClientError
from dotenv import dotenv_values, load_dotenv

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))
load_dotenv(REPO / ".env", override=False)

from clear_pipeline.defs.analysis import taxonomy_sync as tsync  # noqa: E402
from clear_pipeline.defs.analysis.taxonomy import node_key  # noqa: E402
from clear_pipeline.providers import notion  # noqa: E402
from clear_pipeline.providers.s3 import s3_client  # noqa: E402

ARTIFACT_KEY = "artifacts/taxonomy.json"
PROPERTY = "Definition"

#: Notion caps one rich_text run at 2000 characters and the array at 100 runs,
#: so the longest definition here (14,929 chars) needs 8 runs.
_RUN_LIMIT = 2000
_MAX_RUNS = 100
#: Notion allows ~3 requests/second averaged; stay well under it.
_PAUSE_SECONDS = 0.4


def chunk(text: str, limit: int = _RUN_LIMIT) -> list[str]:
    """Split ``text`` into runs of at most ``limit`` chars.

    Breaks at a newline where one is near the boundary, else at a space, so the
    runs line up with the text's own structure. Reading joins them with no
    separator, so a split never changes the value either way.
    """
    runs: list[str] = []
    rest = text
    while len(rest) > limit:
        window = rest[:limit]
        cut = window.rfind("\n")
        if cut < limit - 400:
            cut = window.rfind(" ")
        if cut <= 0:
            cut = limit
        else:
            cut += 1  # keep the separator with the run it ends
        runs.append(rest[:cut])
        rest = rest[cut:]
    if rest:
        runs.append(rest)
    if len(runs) > _MAX_RUNS:
        raise SystemExit(
            f"a definition needs {len(runs)} runs, over Notion's {_MAX_RUNS} limit"
        )
    return runs


def decide(live: str, target: str) -> str:
    """What to do with a page, given its text RIGHT NOW and the target text.

    - ``"skip"``  the live text no longer says the same words as the target, so
      someone edited it since the candidate list was built. Never overwrite.
    - ``"done"``  it already equals the target (a re-run, or a partial run).
    - ``"write"`` same words, different whitespace: the repair this exists for.
    """
    if tsync.normalise(live) != tsync.normalise(target):
        return "skip"
    return "done" if live == target else "write"


def _client(token: str) -> httpx.Client:
    return httpx.Client(
        base_url="https://api.notion.com/v1",
        headers={
            "Authorization": f"Bearer {token}",
            "Notion-Version": "2022-06-28",
            "Content-Type": "application/json",
        },
        timeout=60.0,
    )


def write_definition(client: httpx.Client, page_id: str, text: str) -> None:
    payload = {"properties": {PROPERTY: {
        "rich_text": [{"type": "text", "text": {"content": run}} for run in chunk(text)]
    }}}
    response = client.patch(f"/pages/{page_id}", json=payload)
    if response.status_code >= 400:
        raise SystemExit(
            f"writing page {page_id} failed with HTTP {response.status_code}: "
            f"{response.text[:300]}"
        )


def read_definition(client: httpx.Client, page_id: str) -> str:
    response = client.get(f"/pages/{page_id}")
    if response.status_code >= 400:
        raise SystemExit(
            f"re-reading page {page_id} failed with HTTP {response.status_code}: "
            f"{response.text[:300]}"
        )
    return notion.plain_text(response.json().get("properties", {}).get(PROPERTY))


def _resolve_bucket() -> str:
    """The bucket to read, saying so when the shell overrides ``.env``.

    ``load_dotenv(override=False)`` lets an exported variable win, which is what
    you want for ``S3_BUCKET=clear-prod-media script.py`` — but a stale export
    left in a shell then silently points this at the wrong environment.
    """
    bucket = os.environ.get("S3_BUCKET")
    from_env_file = dotenv_values(REPO / ".env").get("S3_BUCKET")
    if not bucket:
        raise SystemExit(
            "S3_BUCKET is not set — put it in .env or pass it on the command line"
        )
    if from_env_file and bucket != from_env_file:
        print(
            f"note    : S3_BUCKET={bucket!r} comes from the environment and "
            f"overrides .env's {from_env_file!r}"
        )
    return bucket


def _read_artifact(s3, bucket: str) -> dict:
    """The live artifact, with a readable message for the two likely failures."""
    try:
        return json.loads(s3.get_object(Bucket=bucket, Key=ARTIFACT_KEY)["Body"].read())
    except ClientError as exc:
        code = (exc.response.get("Error") or {}).get("Code")
        if code == "NoSuchBucket":
            raise SystemExit(
                f"the bucket {bucket!r} does not exist at this endpoint — check "
                f"`echo $S3_BUCKET` in your shell, since an exported value "
                f"overrides .env. The taxonomy artifacts live in "
                f"clear-dev-media and clear-prod-media."
            ) from exc
        if code in ("NoSuchKey", "404"):
            raise SystemExit(
                f"s3://{bucket}/{ARTIFACT_KEY} does not exist — upload the "
                f"artifacts first (scripts/upload_artifacts.py)"
            ) from exc
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true",
                        help="write to Notion (default is a review-only run)")
    args = parser.parse_args()

    bucket = _resolve_bucket()
    token = os.environ.get("NOTION_TOKEN")
    if not token:
        raise SystemExit("NOTION_TOKEN is not set")

    # Named before it is used: this script writes to the taxonomy's source of
    # truth, so which environment it read from must never be a guess.
    print(f"artifact: s3://{bucket}/{ARTIFACT_KEY}", flush=True)
    artifact = _read_artifact(s3_client(), bucket)
    wanted = {
        node_key((r.get("task"), r.get("l1"), r.get("l2"), r.get("l3"))): r["definition"]
        for r in artifact["nodes"]
    }
    print(f"          {len(wanted)} nodes")

    rows = notion.query_database(tsync.L1_L2_DATABASE)
    nodes = tsync.nodes_from_l1_l2(rows)
    print(f"notion  : {len(nodes)} L1+L2 rows")

    repairs: list[tuple[str, str, str]] = []   # key, page id, artifact text
    reworded: list[str] = []
    missing: list[str] = []
    for node in nodes:
        target = wanted.get(node.key)
        if target is None:
            missing.append(node.key)
            continue
        if target == node.definition:
            continue
        if tsync.normalise(target) != tsync.normalise(node.definition):
            # Genuinely different wording — Notion is the source of truth, so
            # leave it and say so. Overwriting would undo a real edit.
            reworded.append(node.key)
            continue
        if "\n" in target and "\n" not in node.definition:
            repairs.append((node.key, node.page_id, target))

    print(f"\nto repair: {len(repairs)}   "
          f"reworded in Notion (left alone): {len(reworded)}   "
          f"not in the artifact: {len(missing)}")
    if reworded:
        print("  reworded — review by hand, this script will not touch them:")
        for key in reworded:
            print(f"    {key}")
    if missing:
        print("  present in Notion but not in the artifact:")
        for key in missing:
            print(f"    {key}")

    if not repairs:
        print("\nNothing to repair.")
        return 0

    total = sum(text.count("\n") for _, _, text in repairs)
    print(f"\n{total} line break(s) would be restored across {len(repairs)} "
          f"definition(s). Worst first:")
    for key, _, text in sorted(repairs, key=lambda r: -r[2].count("\n"))[:8]:
        print(f"  {text.count(chr(10)):3} breaks  {key}  ({len(chunk(text))} run(s))")

    if not args.apply:
        print("\nReview-only run. Re-run with --apply to write to Notion.")
        return 0

    print("\nwriting…")
    failed = skipped = 0
    for i, (key, page_id, text) in enumerate(repairs, 1):
        with _client(token) as client:
            # Re-read immediately before writing. The candidate list was built
            # from one read of the whole database and the writes then take
            # minutes; a page edited in Notion in between would otherwise be
            # overwritten with the artifact's older wording and reported as a
            # success. Notion has no conditional write, so this narrows the
            # window to one request rather than closing it.
            verdict = decide(read_definition(client, page_id), text)
            if verdict == "skip":
                skipped += 1
                print(f"  [{i:2}/{len(repairs)}] SKIPPED {key}: edited in Notion "
                      f"since this run started — left alone")
                time.sleep(_PAUSE_SECONDS)
                continue
            if verdict == "done":
                print(f"  [{i:2}/{len(repairs)}] ok      {key} (already repaired)")
                time.sleep(_PAUSE_SECONDS)
                continue
            write_definition(client, page_id, text)
            time.sleep(_PAUSE_SECONDS)
            stored = read_definition(client, page_id)
        if stored == text:
            print(f"  [{i:2}/{len(repairs)}] ok      {key}")
        else:
            failed += 1
            print(f"  [{i:2}/{len(repairs)}] MISMATCH {key}: "
                  f"wrote {len(text)} chars, read back {len(stored)}")
        time.sleep(_PAUSE_SECONDS)

    print(f"\n{len(repairs) - failed - skipped} repaired, {failed} mismatched, "
          f"{skipped} skipped (edited while this ran).")
    if failed:
        print("Re-run to retry the mismatches; repairs are idempotent.")
        return 1
    print("Now re-run scripts/sync_taxonomy_from_notion.py — it should report "
          "only the 4 whitespace-only differences.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
