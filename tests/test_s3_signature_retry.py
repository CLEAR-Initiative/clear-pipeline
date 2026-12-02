"""The S3 client's retry for transient gateway signature failures (clear #1833).

Two properties pull against each other: a transient ``SignatureDoesNotMatch`` is
retried so the record survives, while a wrong secret still fails on the first
attempt. The last two tests guard the interception point — the wrap hangs off
boto3's private ``_make_api_call``, so an upgrade renaming it would stop the
retry with no other symptom.
"""

from __future__ import annotations

import boto3
import pytest
from botocore.exceptions import ClientError

from clear_pipeline.defs.signals import lake
from clear_pipeline.providers import s3 as s3mod


def _client_error(code: str, status: int, op: str = "PutObject") -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": f"{code or 'unparseable'} from the gateway"},
         "ResponseMetadata": {"HTTPStatusCode": status}},
        op,
    )


@pytest.fixture(autouse=True)
def _no_sleeping(monkeypatch) -> None:
    """Keep the backoff shape, drop the wall-clock cost."""
    monkeypatch.setattr(s3mod, "_BACKOFF_BASE_SECONDS", 0.0)


@pytest.fixture
def s3_env(monkeypatch) -> None:
    for k, v in {
        "S3_ENDPOINT": "https://s3.example.invalid",
        "S3_REGION": "us-east-1",
        "S3_ACCESS_KEY_ID": "AKIAEXAMPLE",
        "S3_SECRET_ACCESS_KEY": "0" * 32,
    }.items():
        monkeypatch.setenv(k, v)


class Recorder:
    """A stand-in ``_make_api_call``: raises the queued errors, then succeeds."""

    def __init__(self, *errors: ClientError, result: object = None) -> None:
        self._errors = list(errors)
        self._result = result if result is not None else {"ETag": '"ok"'}
        self.calls: list[tuple] = []

    def __call__(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        if self._errors:
            raise self._errors.pop(0)
        return self._result


# ── the transient case: the record survives ──────────────────────────────────

def test_a_transient_signature_failure_is_retried_and_then_succeeds() -> None:
    inner = Recorder(_client_error("SignatureDoesNotMatch", 403))
    wrapped = s3mod._with_signature_retry(inner)

    assert wrapped("PutObject", {"Bucket": "b", "Key": "k"}) == {"ETag": '"ok"'}
    assert len(inner.calls) == 2  # failed once, succeeded on the retry


def test_an_unparseable_error_body_is_retried() -> None:
    """The outage's second record raised an empty code and message: a 400
    with no parseable XML body."""
    inner = Recorder(_client_error("", 400))
    wrapped = s3mod._with_signature_retry(inner)

    assert wrapped("PutObject", {"Bucket": "b", "Key": "k"}) == {"ETag": '"ok"'}
    assert len(inner.calls) == 2


def test_it_gives_up_after_the_attempt_budget() -> None:
    inner = Recorder(*[_client_error("SignatureDoesNotMatch", 403)] * 10)
    wrapped = s3mod._with_signature_retry(inner)

    with pytest.raises(ClientError) as caught:
        wrapped("PutObject", {"Bucket": "b", "Key": "k"})

    assert caught.value.response["Error"]["Code"] == "SignatureDoesNotMatch"
    assert len(inner.calls) == s3mod._MAX_ATTEMPTS


# ── the non-transient cases: fail fast, don't multiply the latency ───────────

@pytest.mark.parametrize(
    ("code", "status"),
    [("InvalidAccessKeyId", 403), ("AccessDenied", 403), ("NoSuchBucket", 404),
     ("NoSuchKey", 404), ("EntityTooLarge", 400)],
)
def test_a_real_error_raises_on_the_first_attempt(code: str, status: int) -> None:
    """A wrong secret fails identically every time — retrying only makes a hard
    failure slower."""
    inner = Recorder(*[_client_error(code, status)] * 10)
    wrapped = s3mod._with_signature_retry(inner)

    with pytest.raises(ClientError):
        wrapped("GetObject", {"Bucket": "b", "Key": "k"})

    assert len(inner.calls) == 1


def test_read_json_still_maps_a_missing_key_to_none() -> None:
    """`lake.read_json` tells "absent" from "broken" by catching NoSuchKey; the
    retry must not delay or swallow that."""

    class MissingKeyS3:
        def __init__(self) -> None:
            self.calls = 0

        def get_object(self, **_kwargs):
            self.calls += 1
            raise _client_error("NoSuchKey", 404, "GetObject")

    fake = MissingKeyS3()
    assert lake.read_json(fake, "bucket", "absent/key.json") is None
    assert fake.calls == 1


# ── the interception point ───────────────────────────────────────────────────

def test_s3_client_wraps_every_operation_at_one_point(s3_env) -> None:
    """Methods and paginators both resolve ``self._make_api_call`` at call time,
    so one wrap covers every call site — the ~20 direct callers included."""
    client = s3mod.s3_client()
    assert s3mod.has_signature_retry(client), "retry wrap not applied"

    # Swap in a recorder to prove the funnel: a plain operation and a
    # paginated one must both reach it.
    recorder = Recorder(result={"IsTruncated": False, "Contents": []})
    client._make_api_call = recorder

    client.put_object(Bucket="b", Key="k", Body=b"x")
    list(client.get_paginator("list_objects_v2").paginate(Bucket="b"))

    assert [args[0] for args, _ in recorder.calls] == ["PutObject", "ListObjectsV2"]


def test_boto3_still_exposes_the_interception_point() -> None:
    """Fail here rather than letting the retry quietly stop applying. botocore
    decorates ``_make_api_call`` itself, hence the marker rather than a
    ``__wrapped__`` check."""
    plain = boto3.client(
        "s3", endpoint_url="https://s3.example.invalid", region_name="us-east-1",
        aws_access_key_id="AKIAEXAMPLE", aws_secret_access_key="0" * 32,
    )
    assert callable(getattr(plain, "_make_api_call", None)), "boto3 moved the funnel"
    assert not s3mod.has_signature_retry(plain)
