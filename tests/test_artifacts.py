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

import importlib.util
import io
import json
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from clear_pipeline import artifacts

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "artifacts"


def fixture_doc(name: str) -> dict:
    """Read a committed fixture straight off disk.

    NOT through `artifacts.load_json`: that follows `CLEAR_ARTIFACTS_DIR`, and
    `conftest.py` deliberately preserves a developer's real export. Going
    through the loader would make these checks read the real partner prose and
    fail on a supported setup — while the committed fixtures, which are what
    they exist to guard, were never looked at.
    """
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))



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
    # budget than the per-record default, and `providers.s3` rebuilds the client
    # between attempts (clear #1806, #1848).
    monkeypatch.setattr("clear_pipeline.providers.s3.s3_client", lambda **_kw: fake)


class ApiCallFakeS3:
    """Shaped like a boto3 client: `get_object` goes through `_make_api_call`,
    which is the method `providers.s3` wraps. A fake that implements only
    `get_object` would bypass the retry entirely and prove nothing."""

    def __init__(self, error: ClientError | None = None, body: bytes | None = None):
        self._error, self._body, self.calls = error, body, []

    def _make_api_call(self, operation_name, api_params=None, *args, **kwargs):
        self.calls.append(operation_name)
        if self._error is not None:
            raise self._error
        return {"Body": io.BytesIO(self._body or b"")}

    def get_object(self, **kwargs):
        return self._make_api_call("GetObject", kwargs)


def test_the_loader_asks_for_the_wider_retry_budget(monkeypatch):
    """One failure here fails a whole analysis run rather than one record, and
    the fetch happens once per process — so the loader does not take the
    per-record default. The rebuilding itself belongs to `providers.s3`
    (clear #1848) and is covered by tests/test_s3_signature_retry.py."""
    monkeypatch.delenv(artifacts.LOCAL_DIR_ENV, raising=False)
    monkeypatch.setenv("S3_BUCKET", "test-bucket")
    seen: dict = {}

    def factory(**kw):
        seen.update(kw)
        return FakeS3(body=b'{"ok": true}')

    monkeypatch.setattr("clear_pipeline.providers.s3.s3_client", factory)

    assert artifacts.load_json("taxonomy.json") == {"ok": True}
    assert seen == {
        "max_attempts": artifacts._S3_CLIENT_ATTEMPTS,
        "backoff_base": artifacts._S3_REBUILD_BACKOFF_SECONDS,
    }


def test_a_transient_rejection_on_the_loader_s_path_recovers(monkeypatch):
    """The seam, through the real wrapper: the loader no longer rebuilds the
    client itself, so this proves its budget is wired to something that does.

    The condition is sticky per client — measured interleaved on 2026-12-02, a
    client that had just failed went 0/4 while one built moments later went
    4/4 — so recovery requires a new client, not a re-issue."""
    from clear_pipeline.providers import s3 as s3mod

    monkeypatch.delenv(artifacts.LOCAL_DIR_ENV, raising=False)
    monkeypatch.setenv("S3_BUCKET", "test-bucket")

    built: list[ApiCallFakeS3] = []

    def build():
        fake = (ApiCallFakeS3(error=_client_error("SignatureDoesNotMatch", 403))
                if not built else ApiCallFakeS3(body=b'{"ok": true}'))
        built.append(fake)
        return fake

    def factory(**_kw):
        client = build()
        client._make_api_call = s3mod._with_signature_retry(client, build, 8, 0.0)
        return client

    monkeypatch.setattr("clear_pipeline.providers.s3.s3_client", factory)

    assert artifacts.load_json("taxonomy.json") == {"ok": True}
    assert len(built) == 2, "the retry must run on a newly built client"
    assert [f.calls for f in built] == [["GetObject"], ["GetObject"]]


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
        # Read directly: this is a claim about the committed fixture, and
        # `load_json` would follow a developer's CLEAR_ARTIFACTS_DIR instead.
        assert fixture_doc(name) is not None


def _load_fixture_builder():
    """The fixture builder, imported without running it.

    Two tests read its allowlists and provenance block, so they assert against
    the same constants the builder writes with rather than a copy that can
    drift. `spec` and `spec.loader` are Optional in the stdlib's types, and a
    None would surface as an unrelated AttributeError on the next line.
    """
    path = Path(__file__).resolve().parent.parent / "scripts" / "build_artifact_fixtures.py"
    spec = importlib.util.spec_from_file_location("build_artifact_fixtures", path)
    assert spec is not None and spec.loader is not None, f"cannot load {path}"
    builder = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(builder)
    return builder


def test_reference_files_are_uploaded_but_never_loaded():
    """The indicator lists ADR-0009 cites are kept in the store as reference and
    read by no code, so they get no fixture — and must not drift into the loaded
    set, where `test_every_declared_artifact_has_a_fixture` would then demand
    one and `load_json` would try to parse a CSV."""
    assert not set(artifacts.ARTIFACT_NAMES) & set(artifacts.REFERENCE_NAMES)
    for name in artifacts.REFERENCE_NAMES:
        assert name.endswith(".csv")
        assert not (FIXTURES / name).exists(), f"{name} is reference-only; no fixture"


def test_the_taxonomy_fixture_is_a_minimal_subset_not_the_whole_hierarchy():
    """A measured subset: every L1, one L1's L2 children, one L2's L3 children —
    41 of 695 nodes, the floor the suite still passes on.

    The names are the partner's, and clear-home ADR-0002 allows only a minimal
    copy in a repository slated to go public, so this asserts the fixture has
    NOT grown back. The ceilings are deliberately just above the real numbers:
    a regeneration that widens `L2_BRANCHES` or `L3_BRANCHES` in
    `scripts/build_artifact_fixtures.py` has to come past this test, and the
    person widening it has to say why.
    """
    doc = fixture_doc("taxonomy.json")
    counts = doc["counts"]
    assert len(doc["nodes"]) == counts["l1"] + counts["l2"] + counts["l3"]
    assert counts["tasks"] == 3
    assert counts["l1"] == 22, "every L1 is kept — the question set has one row per L1"
    assert counts["l2"] < 20, f"{counts['l2']} L2 kept; the real taxonomy has 97"
    assert counts["l3"] < 10, f"{counts['l3']} L3 kept; the real taxonomy has 576"
    assert len(doc["nodes"]) < 60, f"fixture grew to {len(doc['nodes'])} nodes"
    keys = {n["name"] for n in doc["nodes"] if n["level"] == 1}
    assert {"Casualties", "Context", "Displacement"} <= keys


def test_the_fixtures_carry_no_partner_prose():
    """The point of the move. A regeneration that forgets to strip the prose
    puts the partner's definitions back in a repository slated to go public —
    this fails instead (scripts/build_artifact_fixtures.py)."""
    doc = fixture_doc("taxonomy.json")
    definitions = {n["definition"] for n in doc["nodes"]}
    assert definitions == {"<fixture definition>"}, "real definitions in the fixture"

    for node in doc["nodes"]:
        question = node["question"]
        assert question.startswith("<fixture question"), f"real question on {node['name']}"
        assert ". " not in question, f"prose in the question for {node['name']}"

    questions = fixture_doc("analysis_questions_first_level.json")["questions"]
    for row in questions:
        assert row["question"].startswith("<fixture question"), row["name"]


def test_the_fixture_provenance_block_has_no_named_individual():
    """The real artifacts name the framework owner. That is fine in the private
    S3 store and not in a repository about to become public."""
    for name, key in (("taxonomy.json", "source"),
                      ("analysis_questions_first_level.json", "_generated")):
        block = fixture_doc(name)[key]
        assert block["owner"].strip()
        assert "fixture" in json.dumps(block).lower()


def test_a_fixture_row_carries_no_field_outside_the_allowlist():
    """A denylist would let the next export through. If a future taxonomy adds
    a rationale, notes or evaluation-question field, `strip_taxonomy` must not
    copy it into a repository slated to go public — and a test that only
    checked `definition` and `question` would still pass while it did.
    """
    builder = _load_fixture_builder()

    allowed_nodes = {*builder.TAXONOMY_FIELDS, "definition", "question"}
    for node in fixture_doc("taxonomy.json")["nodes"]:
        extra = set(node) - allowed_nodes
        assert not extra, f"{node.get('name')} carries unexpected field(s) {extra}"

    allowed_rows = {*builder.QUESTION_FIELDS, "question"}
    for row in fixture_doc("analysis_questions_first_level.json")["questions"]:
        extra = set(row) - allowed_rows
        assert not extra, f"{row.get('name')} carries unexpected field(s) {extra}"


def test_the_fixture_provenance_block_is_exactly_the_fixture_constant():
    """Not just "contains the word fixture": the real block names the framework
    owner, and only an exact match rules that out."""
    builder = _load_fixture_builder()

    assert fixture_doc("taxonomy.json")["source"] == dict(builder.FIXTURE_PROVENANCE)
    generated = fixture_doc("analysis_questions_first_level.json")["_generated"]
    assert {k: v for k, v in generated.items() if k != "count"} == \
        dict(builder.FIXTURE_PROVENANCE)
