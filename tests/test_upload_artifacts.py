"""The artifact upload's pre-flight checks and its read-back. Pure.

These guard a one-way door: a bad artifact in the store breaks the pipeline at
a distance, and the error surfaces as a failed analysis run rather than as a
bad upload. The checks therefore run the *real* loaders over the export rather
than a copy of their rules, and this file proves each refusal bites.
"""

from __future__ import annotations

import importlib.util
import io
import json
import shutil
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
FIXTURES = REPO / "tests" / "fixtures" / "artifacts"


def _load_script():
    path = REPO / "scripts" / "upload_artifacts.py"
    spec = importlib.util.spec_from_file_location("upload_artifacts", path)
    # Both are Optional in the stdlib's types; a None here would surface as an
    # unrelated AttributeError on the next line.
    assert spec is not None and spec.loader is not None, f"cannot load {path}"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


upload = _load_script()


@pytest.fixture
def export(tmp_path: Path) -> Path:
    """A minimal export that passes every check.

    Built from the committed fixtures for structure, then given real-looking
    prose and provenance — so a test that breaks one thing breaks only that.
    """
    out = tmp_path / "export"
    out.mkdir()

    taxonomy = json.loads((FIXTURES / "taxonomy.json").read_text())
    for node in taxonomy["nodes"]:
        node["definition"] = f"A real definition for {node['name']}."
        node["question"] = f"What is reported about {node['name']}?"
    taxonomy["source"] = {
        "what": "Humanitarian analysis taxonomy.",
        "owner": "The framework owner.",
        "regenerate": "Sync it from Notion.",
    }
    (out / "taxonomy.json").write_text(json.dumps(taxonomy))

    shutil.copy(FIXTURES / "node_output_schemas.json", out / "node_output_schemas.json")

    questions = json.loads((FIXTURES / "analysis_questions_first_level.json").read_text())
    for row in questions["questions"]:
        row["question"] = f"What is reported about {row['name']}?"
    questions["_generated"] = {
        "what": "First-level analysis questions.",
        "owner": "The framework owner.",
        "regenerate": "Sync it from Notion.",
    }
    (out / "analysis_questions_first_level.json").write_text(json.dumps(questions))

    for name in ("indicators_complete.csv", "indicators_constrained.csv"):
        (out / name).write_text("indicator,value\na,1\n")
    return out


def test_a_valid_export_passes_every_check(export: Path):
    assert upload._check_with_the_real_loaders(export) == []


def test_the_public_fixtures_are_refused_in_place_of_the_real_export():
    """They parse, declare the right counts and have non-empty provenance, so
    every structural check passes for them — this is the one that does not."""
    raw = (FIXTURES / "taxonomy.json").read_bytes()
    problems = upload._check_not_fixtures("taxonomy.json", raw)
    assert len(problems) == 1
    assert "<fixture definition>" in problems[0]


def test_a_real_export_is_not_mistaken_for_a_fixture(export: Path):
    raw = (export / "taxonomy.json").read_bytes()
    assert upload._check_not_fixtures("taxonomy.json", raw) == []


def test_an_unknown_archetype_in_the_registry_is_refused(export: Path):
    path = export / "node_output_schemas.json"
    doc = json.loads(path.read_text())
    key = sorted(doc["nodes"])[0]
    doc["nodes"][key]["archetype"] = "NotARealArchetype"
    path.write_text(json.dumps(doc))

    problems = upload._check_with_the_real_loaders(export)
    assert any("unknown archetype" in p for p in problems), problems


def test_a_taxonomy_node_with_no_registry_entry_is_refused(export: Path):
    """`entry_for` falls back to `Described` for a missing key, so this gap is
    silent at run time: the node gets the wrong schema and the asset is green."""
    path = export / "node_output_schemas.json"
    doc = json.loads(path.read_text())
    dropped = sorted(doc["nodes"])[:3]
    for key in dropped:
        del doc["nodes"][key]
    path.write_text(json.dumps(doc))

    problems = upload._check_with_the_real_loaders(export)
    assert any("no registry entry" in p for p in problems), problems
    assert any(dropped[0] in p for p in problems), problems


def test_a_taxonomy_whose_counts_disagree_with_its_nodes_is_refused(export: Path):
    path = export / "taxonomy.json"
    doc = json.loads(path.read_text())
    doc["counts"]["l3"] = doc["counts"]["l3"] + 1
    path.write_text(json.dumps(doc))

    problems = upload._check_with_the_real_loaders(export)
    assert any("count mismatch" in p for p in problems), problems


def test_a_node_missing_its_question_is_refused(export: Path):
    path = export / "taxonomy.json"
    doc = json.loads(path.read_text())
    doc["nodes"][0]["question"] = ""
    path.write_text(json.dumps(doc))

    problems = upload._check_with_the_real_loaders(export)
    assert any("question" in p for p in problems), problems


def test_the_checks_leave_the_artifacts_dir_setting_as_they_found_it(
    export: Path, monkeypatch
):
    """They point the loaders at the export by setting CLEAR_ARTIFACTS_DIR, so
    a developer's own export must survive the call."""
    import os

    from clear_pipeline import artifacts

    monkeypatch.setenv(artifacts.LOCAL_DIR_ENV, "/somewhere/else")
    upload._check_with_the_real_loaders(export)
    assert os.environ[artifacts.LOCAL_DIR_ENV] == "/somewhere/else"


# ── the read-back ────────────────────────────────────────────────────────────

class FakeClient:
    """Stores what it is given, optionally lying about one key."""

    def __init__(self, corrupt: str | None = None):
        self.corrupt, self.objects, self.puts = corrupt, {}, []

    def put_object(self, Bucket, Key, Body, ContentType):  # noqa: N803 — boto3's casing
        self.puts.append(Key)
        self.objects[Key] = b"" if (self.corrupt and self.corrupt in Key) else Body

    def get_object(self, Bucket, Key):  # noqa: N803
        return {"Body": io.BytesIO(self.objects[Key])}


def test_every_object_is_read_back_and_the_upload_reports_success():
    client = FakeClient()
    payloads = {"taxonomy.json": b'{"a": 1}', "node_output_schemas.json": b'{"b": 2}'}
    assert upload.upload_and_verify(client, "bucket", payloads) == 0
    assert client.puts == ["artifacts/taxonomy.json", "artifacts/node_output_schemas.json"]


def test_a_put_that_stored_the_wrong_bytes_fails_the_upload(capsys):
    """The #1848 failure mode: PutObject reported success having written 0
    bytes. Without the read-back this upload would report success too."""
    client = FakeClient(corrupt="node_output_schemas")
    payloads = {"taxonomy.json": b'{"a": 1}', "node_output_schemas.json": b'{"b": 2}'}

    assert upload.upload_and_verify(client, "bucket", payloads) == 1
    err = capsys.readouterr().err
    assert "read back 0" in err
    assert "written so far: taxonomy.json" in err
    assert "MIX of old and new" in err


def test_the_upload_stops_at_the_first_bad_object():
    client = FakeClient(corrupt="taxonomy.json")
    payloads = {"taxonomy.json": b'{"a": 1}', "node_output_schemas.json": b'{"b": 2}'}

    assert upload.upload_and_verify(client, "bucket", payloads) == 1
    assert client.puts == ["artifacts/taxonomy.json"], "must not keep writing"


def test_a_csv_is_not_uploaded_as_json():
    assert upload._content_type("x.csv") == "text/csv"
    assert upload._content_type("x.json") == "application/json"


# ── the identity sidecar (clear #1855) ─────────────────────────────────────
# It is not loaded by the pipeline, but it MUST reach the store: page ids
# survive a rename and node keys do not, so without it in S3 every rename
# reads as one node added and one removed, and passes without
# --allow-key-moves while the analysis stored under the old key is orphaned.


def _sidecar_for(export: Path) -> dict[str, str]:
    """A sidecar that matches the export's taxonomy, as a sync run would write."""
    taxonomy = json.loads((export / "taxonomy.json").read_text())
    return {
        f"{i:032x}": upload.node_key(
            (n.get("task"), n.get("l1"), n.get("l2"), n.get("l3"))
        )
        for i, n in enumerate(taxonomy["nodes"])
    }


def test_the_sidecar_is_neither_loaded_nor_reference_material():
    """Three disjoint sets. If the sidecar drifted into ARTIFACT_NAMES the
    loader would try to parse it as an artifact and the fixture test would
    demand a fixture for it; in REFERENCE_NAMES a test asserting `.csv` fails."""
    assert upload.IDENTITY_SIDECAR not in upload.ARTIFACT_NAMES
    assert upload.IDENTITY_SIDECAR not in upload.REFERENCE_NAMES
    assert upload.IDENTITY_SIDECAR.endswith(".json")
    assert not (FIXTURES / upload.IDENTITY_SIDECAR).exists()


def test_a_sidecar_in_the_export_is_uploaded(export: Path):
    """The finding this fixes: it was written locally and never sent, so the
    store never held one and no rename was ever detectable."""
    (export / upload.IDENTITY_SIDECAR).write_text(json.dumps(_sidecar_for(export)))
    payloads, problems = upload.collect_export(export)
    assert problems == []
    assert upload.IDENTITY_SIDECAR in payloads


def test_an_export_without_a_sidecar_still_uploads(export: Path):
    """The first upload of all was assembled by hand and has no sidecar
    (clear #1806). Requiring one would have blocked it."""
    payloads, problems = upload.collect_export(export)
    assert problems == []
    assert upload.IDENTITY_SIDECAR not in payloads
    assert set(payloads) == {*upload.ARTIFACT_NAMES, *upload.REFERENCE_NAMES}


def test_a_stale_sidecar_in_the_export_blocks_the_whole_upload(export: Path):
    """End to end, not just the checker: a stale sidecar must stop the upload
    rather than ride along beside a taxonomy it no longer describes."""
    stale = _sidecar_for(export)
    stale[next(iter(stale))] = "pillars_1d/casualties/gone"
    (export / upload.IDENTITY_SIDECAR).write_text(json.dumps(stale))
    _, problems = upload.collect_export(export)
    assert any("different taxonomy" in p for p in problems), problems


def test_a_sidecar_describing_a_different_taxonomy_is_refused(export: Path):
    """The failure that matters: a sidecar left over from an earlier sync
    answers "renamed from" with keys that no longer exist."""
    stale = _sidecar_for(export)
    victim = next(iter(stale))
    stale[victim] = "pillars_1d/casualties/a_node_that_no_longer_exists"
    problems = upload._check_identity_sidecar(
        stale, json.loads((export / "taxonomy.json").read_text())
    )
    assert len(problems) == 1
    assert "different taxonomy" in problems[0]


def test_a_matching_sidecar_passes(export: Path):
    assert upload._check_identity_sidecar(
        _sidecar_for(export), json.loads((export / "taxonomy.json").read_text())
    ) == []


def test_a_sidecar_with_an_empty_key_is_refused(export: Path):
    bad = _sidecar_for(export)
    bad[next(iter(bad))] = "  "
    problems = upload._check_identity_sidecar(bad, None)
    assert len(problems) == 1 and "no node key" in problems[0]


def test_an_empty_or_non_object_sidecar_is_refused():
    for doc in ({}, [], "", None):
        problems = upload._check_identity_sidecar(doc, None)
        assert len(problems) == 1, doc
        assert "non-empty object" in problems[0]
