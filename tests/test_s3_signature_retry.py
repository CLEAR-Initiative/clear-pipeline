"""The S3 client's retry for transient gateway signature failures (clear #1833).

Two properties pull against each other: a transient ``SignatureDoesNotMatch`` is
retried so the record survives, while a wrong secret still fails on the first
attempt. The last two tests guard the interception point — the wrap hangs off
boto3's private ``_make_api_call``, so an upgrade renaming it would stop the
retry with no other symptom.
"""

from __future__ import annotations

import io
import logging

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.parsers import create_parser

from clear_pipeline.defs.signals import lake
from clear_pipeline.providers import s3 as s3mod

# S3 speaks rest-xml; `test_boto3_still_exposes_the_interception_point` pins it.
_PARSER = create_parser("rest-xml")


def _client_error(code: str, status: int, op: str = "PutObject") -> ClientError:
    return ClientError(
        {"Error": {"Code": code, "Message": f"{code or 'unparseable'} from the gateway"},
         "ResponseMetadata": {"HTTPStatusCode": status}},
        op,
    )


def _parsed_client_error(status: int, body: bytes, op: str = "PutObject") -> ClientError:
    """The ClientError botocore would really raise, built by running its own
    parser over the response.

    Hand-writing the dict is what hid the gap this covers: given an empty or
    unparseable body botocore reports the bare HTTP status as the code, not the
    empty string a fabricated response suggests."""
    parsed = _PARSER.parse({"status_code": status, "headers": {}, "body": body}, None)
    return ClientError(parsed, op)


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


class FakeClient:
    """Stands in for a boto3 client. Delegates the API call to ``delegate`` (a
    `Recorder`), so assertions about attempt counts still read from one place
    even though the retry now spreads them across rebuilt clients."""

    def __init__(self, delegate, head: dict | None = None) -> None:
        self.delegate = delegate
        self.head = head
        self.deleted: list[tuple] = []

    def _make_api_call(self, operation_name, api_params=None, *a, **kw):
        return self.delegate(operation_name, api_params)

    def head_object(self, Bucket, Key):  # noqa: N803 — boto3's casing
        if self.head is None:
            raise _client_error("NoSuchKey", 404, "HeadObject")
        return self.head

    def delete_object(self, Bucket, Key):  # noqa: N803
        self.deleted.append((Bucket, Key))
        return {}


def wrap(delegate, *, max_attempts: int = 3, head: dict | None = None):
    """The wrapper under test, plus the list of clients it built.

    The signature takes a builder because a retry must run on a NEW client —
    the gateway fault is sticky per client (clear #1848).
    """
    clients: list[FakeClient] = []

    def build() -> FakeClient:
        client = FakeClient(delegate, head=head)
        clients.append(client)
        return client

    wrapped = s3mod._with_signature_retry(build(), build, max_attempts, 0.0)
    return wrapped, clients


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
    wrapped, _clients = wrap(inner, max_attempts=s3mod._MAX_ATTEMPTS)

    assert wrapped("PutObject", {"Bucket": "b", "Key": "k"}) == {"ETag": '"ok"'}
    assert len(inner.calls) == 2  # failed once, succeeded on the retry


@pytest.mark.parametrize(
    ("status", "body", "shape"),
    [
        (403, b"<Error><Code>SignatureDoesNotMatch</Code><Message>no</Message></Error>",
         "the signed-request rejection itself"),
        (400, b"", "an empty 400 body — code becomes the bare status"),
        (400, b"not xml at all", "an unparseable 400 body — likewise"),
        (403, b"", "an empty 403 body — likewise"),
        (400, b"<Error><Code></Code><Message></Message></Error>", "an <Error> with an empty Code"),
    ],
)
def test_the_shapes_botocore_really_raises_are_retried(status, body, shape) -> None:
    """Built through botocore's own parser. A fabricated response dict gets the
    empty-body case wrong — botocore reports the bare HTTP status as the code,
    not the empty string, which the first version of this retry did not
    match."""
    inner = Recorder(_parsed_client_error(status, body))
    wrapped, _clients = wrap(inner, max_attempts=s3mod._MAX_ATTEMPTS)

    assert wrapped("PutObject", {"Bucket": "b", "Key": "k"}) == {"ETag": '"ok"'}, shape
    assert len(inner.calls) == 2, shape


@pytest.mark.parametrize(
    ("status", "body", "shape"),
    [
        (404, b"", "an empty 404 stays a first-attempt miss, for read_json"),
        (403, b"<Error><Code>AccessDenied</Code><Message>no</Message></Error>", "a permissions error"),
        (403, b"<Error><Code>InvalidAccessKeyId</Code><Message>no</Message></Error>", "an unknown key"),
    ],
)
def test_the_parsed_shapes_that_must_not_be_retried(status, body, shape) -> None:
    inner = Recorder(*[_parsed_client_error(status, body)] * 10)
    wrapped, _clients = wrap(inner, max_attempts=s3mod._MAX_ATTEMPTS)

    with pytest.raises(ClientError):
        wrapped("GetObject", {"Bucket": "b", "Key": "k"})

    assert len(inner.calls) == 1, shape


def test_it_gives_up_after_the_attempt_budget() -> None:
    inner = Recorder(*[_client_error("SignatureDoesNotMatch", 403)] * 10)
    wrapped, _clients = wrap(inner, max_attempts=s3mod._MAX_ATTEMPTS)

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
    wrapped, _clients = wrap(inner, max_attempts=s3mod._MAX_ATTEMPTS)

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
    # The parser the error-shape tests build their responses with.
    assert plain.meta.service_model.protocol == "rest-xml"


# ── the body must survive a retry (clear #1848) ──────────────────────────────

class BotocoreLike:
    """Mimics the one behaviour that caused the corruption: botocore REPLACES
    ``api_params["Body"]`` with a BytesIO and leaves it at EOF. Proven against
    the real client — bytes in, BytesIO at EOF out."""

    def __init__(self, fail_first: int = 1) -> None:
        self.fail_first = fail_first
        self.sent: list[bytes] = []

    def __call__(self, operation_name, api_params=None):
        body = (api_params or {}).get("Body")
        raw = body.read() if hasattr(body, "read") else (body or b"")
        self.sent.append(raw)
        if api_params is not None and "Body" in api_params:
            api_params["Body"] = io.BytesIO(raw)
            api_params["Body"].read()  # leave it at EOF, as botocore does
        if len(self.sent) <= self.fail_first:
            raise _client_error("SignatureDoesNotMatch", 403)
        return {"ETag": '"ok"'}


def test_a_retried_put_sends_the_full_body_not_an_exhausted_stream():
    """The regression. Before this fix the retry re-sent the BytesIO botocore
    had left at EOF, so the object landed with 0 bytes — and the call returned
    success, so the pipeline recorded the record as written (clear #1848)."""
    delegate = BotocoreLike(fail_first=1)
    wrapped, clients = wrap(delegate, max_attempts=3)

    wrapped("PutObject", {"Bucket": "b", "Key": "k", "Body": b'{"n":1}'})

    assert delegate.sent == [b'{"n":1}', b'{"n":1}'], "the retry sent a different body"
    assert len(clients) == 2, "the retry must run on a newly built client"


def test_a_seekable_stream_is_rewound_before_the_retry():
    delegate = BotocoreLike(fail_first=1)
    wrapped, _clients = wrap(delegate, max_attempts=3)

    wrapped("PutObject", {"Bucket": "b", "Key": "k", "Body": io.BytesIO(b"abcd")})

    assert delegate.sent == [b"abcd", b"abcd"]


def test_a_non_seekable_body_is_not_retried():
    """Replaying one is impossible, and pretending otherwise is the bug."""

    class Unseekable:
        def __init__(self) -> None:
            self._data = b"xyz"

        def read(self, *_a):
            data, self._data = self._data, b""
            return data

        def seekable(self):
            return False

    delegate = BotocoreLike(fail_first=1)
    wrapped, clients = wrap(delegate, max_attempts=3)

    with pytest.raises(ClientError):
        wrapped("PutObject", {"Bucket": "b", "Key": "k", "Body": Unseekable()})
    assert len(delegate.sent) == 1, "must not re-send an unreplayable body"
    assert len(clients) == 1


# ── give-up cleanup, narrowly ────────────────────────────────────────────────

@pytest.mark.parametrize("head", [{"ContentLength": 0}, {"ContentLength": 4096}, None])
def test_giving_up_never_deletes_anything(head, caplog):
    """A HEAD cannot tell "my failed write left 0 bytes" from "a 0-byte object
    was already here", and an empty ReliefWeb week writes an empty
    `<week>.staged.jsonl` marker that `_is_first_ingest` keys off — deleting it
    re-runs the 90-day backfill. So a failed write reports and leaves the data
    alone (clear #1848). With the body restored, PutObject is atomic anyway:
    the key keeps its previous content or never appears."""
    delegate = BotocoreLike(fail_first=99)
    wrapped, clients = wrap(delegate, max_attempts=2, head=head)

    with pytest.raises(ClientError):
        wrapped("PutObject", {"Bucket": "b", "Key": "k", "Body": b'{"n":1}'})

    assert all(c.deleted == [] for c in clients), "cleanup must never delete"


def test_an_empty_object_after_a_failed_write_is_reported(caplog):
    delegate = BotocoreLike(fail_first=99)
    wrapped, _clients = wrap(delegate, max_attempts=2, head={"ContentLength": 0})

    with caplog.at_level(logging.WARNING):
        with pytest.raises(ClientError):
            wrapped("PutObject", {"Bucket": "b", "Key": "k", "Body": b'{"n":1}'})

    assert any("holds 0 bytes" in r.getMessage() for r in caplog.records)


def test_a_read_that_gives_up_checks_nothing():
    delegate = BotocoreLike(fail_first=99)
    wrapped, clients = wrap(delegate, max_attempts=2, head={"ContentLength": 0})

    with pytest.raises(ClientError):
        wrapped("GetObject", {"Bucket": "b", "Key": "k"})

    assert all(c.deleted == [] for c in clients)
