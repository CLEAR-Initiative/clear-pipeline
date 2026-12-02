"""The artifact store: where partner-derived data comes from (clear #1806).

The taxonomy, its schema registry and the situation questions are not in this
repository. Two things need pinning:

- the loader prefers ``CLEAR_ARTIFACTS_DIR`` and otherwise fetches
  ``artifacts/<name>`` from ``S3_BUCKET``, and says something useful when the
  artifact is absent — the failure lands far from its cause, in a Dagster run
  rather than at a bad upload;
- the committed fixtures carry the taxonomy's *structure* and none of its
  prose. That is the whole premise of the move, and it is one careless
  regeneration away from being untrue, so it is asserted rather than trusted.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from clear_pipeline import artifacts

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "artifacts"


@pytest.fixture(autouse=True)
def _clear_cache():
    artifacts.clear_cache()
    yield
    artifacts.clear_cache()


# ── the local source ─────────────────────────────────────────────────────────

def test_the_local_directory_wins_over_s3(monkeypatch, tmp_path):
    monkeypatch.setenv(artifacts.LOCAL_DIR_ENV, str(tmp_path))
    (tmp_path / "thing.json").write_text('{"hello": "local"}', encoding="utf-8")
    # No S3 env at all: proof nothing reached for the network.
    monkeypatch.delenv("S3_BUCKET", raising=False)

    assert artifacts.load_json("thing.json") == {"hello": "local"}


def test_a_missing_local_artifact_names_the_override_and_the_path(monkeypatch, tmp_path):
    monkeypatch.setenv(artifacts.LOCAL_DIR_ENV, str(tmp_path))
    with pytest.raises(FileNotFoundError) as caught:
        artifacts.load_json("absent.json")
    message = str(caught.value)
    assert artifacts.LOCAL_DIR_ENV in message
    assert "absent.json" in message


def test_each_artifact_is_read_once(monkeypatch, tmp_path):
    """The taxonomy is ~590 KB and fifteen modules load it."""
    monkeypatch.setenv(artifacts.LOCAL_DIR_ENV, str(tmp_path))
    path = tmp_path / "counted.json"
    path.write_text("[1]", encoding="utf-8")

    reads = {"n": 0}
    real = artifacts._read_local

    def counting(directory, name):
        reads["n"] += 1
        return real(directory, name)

    monkeypatch.setattr(artifacts, "_read_local", counting)
    for _ in range(4):
        assert artifacts.load_json("counted.json") == [1]
    assert reads["n"] == 1


# ── the S3 source ────────────────────────────────────────────────────────────

class FakeS3:
    def __init__(self, body: bytes | None = None, error: ClientError | None = None):
        self._body = body
        self._error = error
        self.calls: list[tuple[str, str]] = []

    def get_object(self, Bucket, Key):  # noqa: N803 — boto3's casing
        self.calls.append((Bucket, Key))
        if self._error:
            raise self._error
        import io
        return {"Body": io.BytesIO(self._body or b"")}


def _client_error(code: str, status: int) -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": code}, "ResponseMetadata": {"HTTPStatusCode": status}},
        "GetObject",
    )


def _use_s3(monkeypatch, fake: FakeS3, bucket: str = "test-bucket"):
    monkeypatch.delenv(artifacts.LOCAL_DIR_ENV, raising=False)
    monkeypatch.setenv("S3_BUCKET", bucket)
    # Accepts the retry-budget keywords: the artifact fetch asks for a wider
    # budget than the per-record default (clear #1806).
    monkeypatch.setattr("clear_pipeline.providers.s3.s3_client", lambda **_kw: fake)


def test_a_signature_rejection_rebuilds_the_client(monkeypatch):
    """The condition is sticky per client, so re-issuing on the same one does
    not clear it. Measured on 2026-12-02: a client that failed kept failing
    4/4 while one built moments later in the same window succeeded 4/4. So the
    retry axis is the client, and each attempt must be a fresh build."""
    monkeypatch.delenv(artifacts.LOCAL_DIR_ENV, raising=False)
    monkeypatch.setenv("S3_BUCKET", "test-bucket")
    monkeypatch.setattr(artifacts, "_S3_REBUILD_BACKOFF_SECONDS", 0.0)

    built: list[FakeS3] = []

    def factory(**kw):
        # Re-issuing is known not to help, so each build must not also sit
        # through the client-level backoff first.
        assert kw.get("max_attempts") == 1
        fake = (FakeS3(error=_client_error("SignatureDoesNotMatch", 403))
                if len(built) < 2 else FakeS3(body=b'{"ok": true}'))
        built.append(fake)
        return fake

    monkeypatch.setattr("clear_pipeline.providers.s3.s3_client", factory)

    assert artifacts.load_json("taxonomy.json") == {"ok": True}
    assert len(built) == 3, "each attempt must build a new client"
    # Each failing client was tried exactly once, not retried in place.
    assert [len(f.calls) for f in built] == [1, 1, 1]


def test_it_gives_up_after_the_rebuild_budget(monkeypatch):
    monkeypatch.delenv(artifacts.LOCAL_DIR_ENV, raising=False)
    monkeypatch.setenv("S3_BUCKET", "test-bucket")
    monkeypatch.setattr(artifacts, "_S3_REBUILD_BACKOFF_SECONDS", 0.0)
    monkeypatch.setattr(artifacts, "_S3_CLIENT_ATTEMPTS", 3)
    builds = {"n": 0}

    def factory(**_kw):
        builds["n"] += 1
        return FakeS3(error=_client_error("SignatureDoesNotMatch", 403))

    monkeypatch.setattr("clear_pipeline.providers.s3.s3_client", factory)

    with pytest.raises(ClientError):
        artifacts.load_json("taxonomy.json")
    assert builds["n"] == 3


def test_a_non_transient_error_is_not_retried_by_rebuilding(monkeypatch):
    """AccessDenied is a credentials problem: rebuilding eight clients would
    only make a hard failure eight times slower."""
    monkeypatch.delenv(artifacts.LOCAL_DIR_ENV, raising=False)
    monkeypatch.setenv("S3_BUCKET", "test-bucket")
    builds = {"n": 0}

    def factory(**_kw):
        builds["n"] += 1
        return FakeS3(error=_client_error("AccessDenied", 403))

    monkeypatch.setattr("clear_pipeline.providers.s3.s3_client", factory)

    with pytest.raises(ClientError):
        artifacts.load_json("taxonomy.json")
    assert builds["n"] == 1


def test_it_fetches_the_prefixed_key_from_the_bucket(monkeypatch):
    fake = FakeS3(body=b'{"hello": "s3"}')
    _use_s3(monkeypatch, fake)

    assert artifacts.load_json("taxonomy.json") == {"hello": "s3"}
    assert fake.calls == [("test-bucket", "artifacts/taxonomy.json")]


def test_a_missing_key_names_the_bucket_and_the_upload_script(monkeypatch):
    _use_s3(monkeypatch, FakeS3(error=_client_error("NoSuchKey", 404)))

    with pytest.raises(FileNotFoundError) as caught:
        artifacts.load_json("taxonomy.json")
    message = str(caught.value)
    assert "s3://test-bucket/artifacts/taxonomy.json" in message
    assert "upload_artifacts.py" in message


def test_any_other_s3_error_propagates(monkeypatch):
    """AccessDenied is a credentials problem, not a missing artifact; turning it
    into FileNotFoundError would send the reader to the upload script."""
    _use_s3(monkeypatch, FakeS3(error=_client_error("AccessDenied", 403)))

    with pytest.raises(ClientError):
        artifacts.load_json("taxonomy.json")


def test_without_a_bucket_it_says_what_is_missing(monkeypatch):
    monkeypatch.delenv(artifacts.LOCAL_DIR_ENV, raising=False)
    monkeypatch.delenv("S3_BUCKET", raising=False)

    with pytest.raises(RuntimeError) as caught:
        artifacts.load_json("taxonomy.json")
    message = str(caught.value)
    assert "S3_BUCKET" in message
    assert artifacts.LOCAL_DIR_ENV in message


# ── the fixtures ─────────────────────────────────────────────────────────────

def test_every_declared_artifact_has_a_fixture():
    """So a new artifact cannot be added to the loader and missed here, which
    would only surface as a failing Dagster run."""
    for name in artifacts.ARTIFACT_NAMES:
        assert (FIXTURES / name).is_file(), f"no fixture for {name}"
        assert artifacts.load_json(name) is not None


def test_reference_files_are_uploaded_but_never_loaded():
    """The indicator lists ADR-0009 cites are kept in the store as reference and
    read by no code, so they get no fixture — and must not drift into the loaded
    set, where `test_every_declared_artifact_has_a_fixture` would then demand
    one and `load_json` would try to parse a CSV."""
    assert not set(artifacts.ARTIFACT_NAMES) & set(artifacts.REFERENCE_NAMES)
    for name in artifacts.REFERENCE_NAMES:
        assert name.endswith(".csv")
        assert not (FIXTURES / name).exists(), f"{name} is reference-only; no fixture"


def test_the_taxonomy_fixture_keeps_the_structure():
    doc = artifacts.load_json("taxonomy.json")
    assert doc["counts"] == {"tasks": 3, "l1": 22, "l2": 97, "l3": 576}
    assert len(doc["nodes"]) == 695
    keys = {n["name"] for n in doc["nodes"] if n["level"] == 1}
    assert {"Casualties", "Context", "Displacement"} <= keys


def test_the_fixtures_carry_no_partner_prose():
    """The point of the move. A regeneration that forgets to strip the prose
    puts the partner's definitions back in a repository slated to go public —
    this fails instead (scripts/build_artifact_fixtures.py)."""
    doc = artifacts.load_json("taxonomy.json")
    definitions = {n["definition"] for n in doc["nodes"]}
    assert definitions == {"<fixture definition>"}, "real definitions in the fixture"

    for node in doc["nodes"]:
        question = node["question"]
        assert question.startswith("<fixture question"), f"real question on {node['name']}"
        assert ". " not in question, f"prose in the question for {node['name']}"

    questions = artifacts.load_json("analysis_questions_first_level.json")["questions"]
    for row in questions:
        assert row["question"].startswith("<fixture question"), row["name"]


def test_the_fixture_provenance_block_has_no_named_individual():
    """The real artifacts name the framework owner. That is fine in the private
    S3 store and not in a repository about to become public."""
    for name, key in (("taxonomy.json", "source"),
                      ("analysis_questions_first_level.json", "_generated")):
        block = artifacts.load_json(name)[key]
        assert block["owner"].strip()
        assert "fixture" in json.dumps(block).lower()
