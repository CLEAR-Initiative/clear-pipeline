"""Fetch the artifacts from a real S3 store and check what is actually there.

Opt-in. `tests/test_artifacts.py` covers the loader's logic against a stubbed
client and always runs; this answers a different question that no stub can —
**is the right thing in this environment's bucket?** An artifact that is absent,
truncated, or accidentally the test fixture passes every unit test and then
fails a Dagster run.

Needs real credentials, so it is skipped unless asked for explicitly:

    CLEAR_ARTIFACTS_S3_CHECK=1 uv run pytest tests/test_artifacts_s3_live.py -v

with `S3_BUCKET` and the `S3_*` credentials in the environment — `.env` for dev,
or exported for another environment. The opt-in flag is separate from the
credentials on purpose: CI may one day hold S3 credentials for another job, and
that must not silently turn the unit suite into a network test.

Run it after `scripts/upload_artifacts.py`, per environment. It is the check
that the upload landed, which the upload script itself cannot make — it writes
and never reads back (clear #1806).
"""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest
from dotenv import load_dotenv

from clear_pipeline import artifacts

OPT_IN = "CLEAR_ARTIFACTS_S3_CHECK"

# Before `pytestmark` is built, because the skip below reads S3_BUCKET at
# collection time. The documented dev command puts the S3 settings in `.env`
# only, and nothing else in the suite loads it — so without this the check
# silently skips every test and reports success for a bucket it never
# contacted. `override=False` keeps an exported environment (another bucket)
# winning over the dev defaults in `.env`.
load_dotenv(Path(__file__).resolve().parent.parent / ".env", override=False)

pytestmark = [
    pytest.mark.skipif(
        not os.environ.get(OPT_IN),
        reason=f"set {OPT_IN}=1 (and the S3_* environment) to check a real bucket",
    ),
    pytest.mark.skipif(
        not os.environ.get("S3_BUCKET"),
        reason="S3_BUCKET is not set",
    ),
]


def _slug(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", value.strip().lower()).strip("_")


@pytest.fixture(autouse=True)
def _really_use_s3(monkeypatch):
    """conftest points the loader at the fixtures for the whole run. Undo that
    here, which is the entire point of this file."""
    monkeypatch.delenv(artifacts.LOCAL_DIR_ENV, raising=False)
    artifacts.clear_cache()
    yield
    artifacts.clear_cache()


def test_every_loaded_artifact_is_present_and_parses():
    for name in artifacts.ARTIFACT_NAMES:
        doc = artifacts.load_json(name)
        assert doc, f"{name} fetched but empty"


def test_the_reference_files_are_present_too():
    """Not JSON, so not loadable — HEAD them instead."""
    from clear_pipeline.providers.s3 import s3_client

    client = s3_client(max_attempts=6)
    bucket = os.environ["S3_BUCKET"]
    for name in artifacts.REFERENCE_NAMES:
        head = client.head_object(Bucket=bucket, Key=artifacts.s3_key(name))
        assert head["ContentLength"] > 0, f"{name} is empty in {bucket}"


def test_the_store_holds_the_real_taxonomy_not_the_fixture():
    """The failure this is really for. The fixture parses, has the right counts
    and satisfies the loader — so a fixture uploaded by mistake would look
    healthy right up until an analyst was asked to answer `<fixture question>`.
    """
    doc = artifacts.load_json("taxonomy.json")
    definitions = [n.get("definition") or "" for n in doc["nodes"]]
    questions = [n.get("question") or "" for n in doc["nodes"]]

    assert not any(d.startswith("<fixture") for d in definitions), "fixture in the store"
    assert not any(q.startswith("<fixture") for q in questions), "fixture in the store"
    # Real definitions are prose: the shortest real one is far longer than the
    # placeholder, and the longest runs to ~15k characters.
    assert max(len(d) for d in definitions) > 1000


def test_the_taxonomy_matches_its_declared_counts():
    doc = artifacts.load_json("taxonomy.json")
    counts = doc["counts"]
    by_level = {lvl: sum(1 for n in doc["nodes"] if n["level"] == lvl) for lvl in (1, 2, 3)}
    assert (by_level[1], by_level[2], by_level[3]) == (counts["l1"], counts["l2"], counts["l3"])
    assert len({n["task"] for n in doc["nodes"]}) == counts["tasks"]


def test_the_store_holds_the_whole_taxonomy():
    """The absolute shape, asserted here and nowhere else.

    The unit suite runs against a deliberate 41-node subset — the names are
    the partner's, and clear-home ADR-0002 allows only a minimal copy in this
    repository — so no unit test can make this claim. A store holding a
    truncated taxonomy would pass every one of them and then under-analyse
    every country, silently.
    """
    doc = artifacts.load_json("taxonomy.json")
    assert doc["counts"] == {"tasks": 3, "l1": 22, "l2": 97, "l3": 576}
    assert len(doc["nodes"]) == 695
    assert tuple(sorted({n["task"] for n in doc["nodes"]})) == (
        "Pillars 1D", "Pillars 2D", "Sectors",
    )


def test_the_stored_registry_covers_every_one_of_the_695_nodes():
    """`entry_for` falls back to `Described` for a key it lacks, so a registry
    uploaded against an older taxonomy gives those nodes the wrong schema and
    the asset still reports green."""
    registry = artifacts.load_json("node_output_schemas.json")["nodes"]
    assert len(registry) == 695


def test_the_schema_registry_covers_the_stored_taxonomy():
    """The two are uploaded independently, so a stale one beside a fresh one is
    possible in a way it never was while both were committed together."""
    taxonomy = artifacts.load_json("taxonomy.json")
    registry = artifacts.load_json("node_output_schemas.json")["nodes"]

    keys = {
        "/".join(_slug(p) for p in (n["task"], n["l1"], n["l2"], n["l3"]) if p)
        for n in taxonomy["nodes"]
    }
    assert sorted(keys - set(registry))[:5] == [], "stored nodes with no schema entry"
    assert sorted(set(registry) - keys)[:5] == [], "schema entries for nodes that are gone"


def test_the_question_set_is_whole_and_declares_its_provenance():
    doc = artifacts.load_json("analysis_questions_first_level.json")
    rows = doc["questions"]
    assert len(rows) == 22
    assert all((r.get("question") or "").strip() for r in rows)
    assert not any((r["question"]).startswith("<fixture") for r in rows), "fixture in the store"
    gen = doc["_generated"]
    assert gen["owner"].strip() and gen["regenerate"].strip()
