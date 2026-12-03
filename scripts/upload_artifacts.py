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
  :data:`clear_pipeline.artifacts.REFERENCE_NAMES` is present and non-empty —
  those are reference material the pipeline never loads, uploaded so that
  untracking them does not lose them;
- the export is then validated **by the real loaders** — ``taxonomy._load``,
  ``schema_registry._load`` and ``load_analysis_questions`` run against it —
  rather than by a copy of their checks here, which drifts from them. Every
  taxonomy node must also have a registry entry: ``entry_for`` falls back to
  ``Described`` for a missing key, so that gap is otherwise silent;
- the taxonomy and the question set each carry a provenance block naming the
  owner and how to regenerate. The fixtures keep that block's shape, but only
  the real artifact can carry the real values, so this is the gate for it;
- no file carries a test-fixture placeholder, so the public structure-only
  fixtures cannot be uploaded in place of the real export.

After each write the object is read back and compared by sha256. A PutObject
that reports success can still have stored the wrong bytes — a retried upload
wrote 0 bytes and reported success as recently as clear #1848 — and these
artifacts are read as a set, so a silent bad write means a new taxonomy beside
an old registry.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO / "src"))

from dotenv import load_dotenv  # noqa: E402

from clear_pipeline import artifacts  # noqa: E402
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


def _content_type(name: str) -> str:
    return "text/csv" if name.endswith(".csv") else "application/json"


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


#: Placeholders the public test fixtures carry. The fixtures parse, declare the
#: right counts and have non-empty provenance fields, so every structural check
#: passes for them — only looking for these strings keeps a fixture directory
#: from being uploaded as if it were the real export.
FIXTURE_MARKERS: tuple[str, ...] = ("<fixture definition>", "<fixture question")


def _check_with_the_real_loaders(src: Path) -> list[str]:
    """Validate by loading, instead of re-implementing what the loaders check.

    A hand-written copy of `taxonomy._load` drifts from it — this one already
    had: it required a `definition` the loader does not. Worse, the registry got
    no content check at all, so an unknown archetype or a node key missing from
    it uploaded cleanly and then gave every affected node `Described` instead of
    its intended schema, which the asset reports green.

    So point the loaders at the export and run them. Whatever the pipeline would
    reject at run time is rejected here instead.
    """
    problems: list[str] = []
    from clear_pipeline.defs.analysis import schema_registry, taxonomy
    from clear_pipeline.defs.situation import questions

    # Each loader memoises its parse, and so does `artifacts.load_json`. Clear
    # all of them, not just the artifact cache: anything already loaded in this
    # process would otherwise be validated instead of the export on disk — the
    # export would pass on the strength of a different file.
    def _reset() -> None:
        artifacts.clear_cache()
        # Named directly, not probed with getattr: if one of these is renamed
        # this must break loudly rather than quietly stop clearing a cache.
        taxonomy._load.cache_clear()
        schema_registry._load.cache_clear()
        questions._cached_questions.cache_clear()

    previous = os.environ.get(artifacts.LOCAL_DIR_ENV)
    os.environ[artifacts.LOCAL_DIR_ENV] = str(src)
    _reset()
    try:

        nodes: tuple = ()
        try:
            nodes = taxonomy._load()
        except Exception as exc:  # noqa: BLE001 — report, don't abort the pass
            problems.append(f"taxonomy.json: {exc}")

        registry: dict = {}
        try:
            registry = schema_registry._load()
        except Exception as exc:  # noqa: BLE001
            problems.append(f"node_output_schemas.json: {exc}")

        try:
            rows = questions.load_analysis_questions()
            if not rows:
                problems.append("analysis_questions_first_level.json: no usable questions")
        except Exception as exc:  # noqa: BLE001
            problems.append(f"analysis_questions_first_level.json: {exc}")

        # Every taxonomy node needs a registry entry. `entry_for` falls back to
        # `Described` for a missing key, so this gap is silent at run time.
        if nodes and registry:
            missing = sorted({n.key for n in nodes} - set(registry))
            if missing:
                problems.append(
                    f"node_output_schemas.json: {len(missing)} taxonomy node(s) have no "
                    f"registry entry, e.g. {missing[:3]}"
                )
    finally:
        if previous is None:
            os.environ.pop(artifacts.LOCAL_DIR_ENV, None)
        else:
            os.environ[artifacts.LOCAL_DIR_ENV] = previous
        # Leave no cached view of the export behind for whatever runs next.
        _reset()
    return problems


def _check_not_fixtures(name: str, raw: bytes) -> list[str]:
    text = raw.decode("utf-8", errors="replace")
    found = [m for m in FIXTURE_MARKERS if m in text]
    if not found:
        return []
    return [
        f"{name}: carries the test fixture placeholder {found[0]!r} — this is the "
        f"public structure-only fixture, not the real export"
    ]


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
        problems += _check_not_fixtures(name, raw)

    # Only once every file is present and parses — the loaders would otherwise
    # fail on the missing one and bury the real problem.
    if not problems:
        problems += _check_with_the_real_loaders(args.src)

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

    return upload_and_verify(s3_client(), bucket, payloads)


def upload_and_verify(client, bucket: str, payloads: dict[str, bytes]) -> int:
    """Write every payload, reading each one back before the next.

    A PutObject that reports success can still have stored the wrong bytes — a
    retried upload wrote 0 bytes and reported success as recently as clear
    #1848 — and these artifacts are read as a set, so one silent bad write
    leaves a new taxonomy beside an old registry. Stopping on the first
    mismatch keeps the damage to what it names.
    """
    written: list[str] = []
    for name, raw in payloads.items():
        client.put_object(
            Bucket=bucket, Key=s3_key(name), Body=raw, ContentType=_content_type(name),
        )
        stored = client.get_object(Bucket=bucket, Key=s3_key(name))["Body"].read()
        if hashlib.sha256(stored).hexdigest() != hashlib.sha256(raw).hexdigest():
            print(
                f"\n{name}: uploaded {len(raw):,} bytes but read back "
                f"{len(stored):,} — the store does not hold what we sent.",
                file=sys.stderr,
            )
            print(f"written so far: {', '.join(written) or 'none'}", file=sys.stderr)
            print(
                "The store is now a MIX of old and new artifacts. Re-run this "
                "command; it is idempotent and overwrites every object.",
                file=sys.stderr,
            )
            return 1
        written.append(name)
        print(f"  verified {name}")
    print(f"uploaded and verified {len(written)} file(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
