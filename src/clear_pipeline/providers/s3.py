"""Shared S3 client for the reliefweb + knowledge-base pipeline.

One construction point so auth, endpoint, and request config don't drift
across the assets that read and write S3.

`when_required` checksum config: boto3 >= 1.36 defaults to streaming an
aws-chunked CRC32 checksum on PutObject, which the S3-compatible backend
behind ``S3_ENDPOINT`` rejects with ``NotImplemented: Transfering payloads
in multiple chunks using aws-chunked is not supported``. ``when_required``
attaches a checksum only when the operation mandates one — PutObject does
not — so uploads go as a single, unchunked payload.

Signature retry: the RGW behind ``S3_ENDPOINT`` intermittently rejects a
*correctly* signed request with ``SignatureDoesNotMatch`` (403). botocore
retries sockets, 5xx and throttling — not a 403 — and both ingest factories
swallow per-record failures before Dagster's retry policy sees them, so two
blips on 2026-12-02 each cost a record, one batch losing two Dataminr alerts.
Wrapped here because every operation, paginators included, funnels through
``_make_api_call`` (clear #1833).
"""

import functools
import logging
import os
import time
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)

# A wrong secret fails identically every attempt, so only the gateway's
# validation blip is retried; every operation we issue is idempotent. "" covers
# an <Error> element whose Code is empty.
_TRANSIENT_SIGNATURE_CODES = frozenset({"SignatureDoesNotMatch", ""})

# Given an empty or unparseable body botocore reports the bare HTTP status as
# the code (`_parse_error_from_http_status`), so the blip can also arrive as
# "400"/"403" with nothing else to go on. 404 is deliberately absent:
# `lake.read_json` reads it as "absent", and retrying would delay every
# missing-key lookup.
_TRANSIENT_STATUS_FALLBACKS = frozenset({400, 403})

# The default is short because most callers sit in per-record loops, where one
# failing record must not stall a batch of 80: 3 attempts add ≤ 1.5s. A caller
# for whom a single failure is fatal passes a wider budget to `s3_client`.
_MAX_ATTEMPTS = 3
_BACKOFF_BASE_SECONDS = 0.5

# Our own marker — botocore already sets ``__wrapped__`` on ``_make_api_call``,
# so that alone cannot tell whether the retry is applied.
_RETRY_ATTR = "_clear_signature_retry"


def _is_transient_signature_error(exc: ClientError) -> bool:
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return False
    code = ((response.get("Error") or {}).get("Code") or "").strip()
    if code in _TRANSIENT_SIGNATURE_CODES:
        return True
    # No S3 error code is a bare number, so code == status means botocore
    # recovered no code at all and fell back to the HTTP status.
    status = (response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
    return code == str(status) and status in _TRANSIENT_STATUS_FALLBACKS


def _body_restorer(api_params: Any):
    """How to make ``api_params`` sendable again, or None if it cannot be.

    botocore does not treat the params dict as read-only: it **replaces**
    ``Body`` with a ``BytesIO`` and leaves it at EOF. Re-sending the same dict
    therefore uploads nothing, which is how the first version of this retry
    wrote 0-byte objects and reported success (clear #1848).

    `bytes` are restored by assignment and a seekable stream by rewinding. A
    non-seekable stream cannot be replayed at all — retrying one is precisely
    the bug — so it gets no restorer and no retry.
    """
    if not isinstance(api_params, dict) or "Body" not in api_params:
        return lambda: None  # nothing to replay
    body = api_params["Body"]
    if isinstance(body, (bytes, bytearray, str)):
        original = bytes(body) if isinstance(body, bytearray) else body

        def restore_value() -> None:
            api_params["Body"] = original

        return restore_value
    seek = getattr(body, "seek", None)
    seekable = getattr(body, "seekable", None)
    if callable(seek) and (seekable is None or seekable()):
        def rewind() -> None:
            api_params["Body"] = body
            body.seek(0)

        return rewind
    return None


def _report_empty_object(client, api_params: dict, operation_name: str) -> None:
    """Warn — never delete — if a failed write left an empty object behind.

    An earlier version of this deleted it, which was wrong twice over. A HEAD
    cannot tell "my failed write left 0 bytes" from "a 0-byte object was
    already here", and some writers store legitimately empty objects: an empty
    ReliefWeb week writes an empty ``<week>.staged.jsonl`` marker, and
    ``_is_first_ingest`` keys off *any* object under the country's prefix — so
    deleting that marker re-runs the 90-day backfill. A successful write
    landing between the HEAD and the delete would go too.

    Proving "this call created it and nothing has replaced it" would need a
    HEAD before every write plus an atomic conditional delete, and would still
    race. It is also unnecessary: with the body restored above, a failed
    ``PutObject`` leaves the key at its previous content or absent, because the
    operation is atomic. The 0-byte objects that prompted this came from
    re-sending a consumed body, which no longer happens — so this only
    reports, and leaves the data alone (clear #1848).
    """
    if operation_name != "PutObject":
        return
    bucket, key = api_params.get("Bucket"), api_params.get("Key")
    if not bucket or not key:
        return
    try:
        head = client.head_object(Bucket=bucket, Key=key)
    except Exception:  # noqa: BLE001 — diagnosis must not mask the write's error
        return
    if head.get("ContentLength") == 0:
        logger.warning(
            "[S3] after a failed write, s3://%s/%s holds 0 bytes — left in place; "
            "check whether it predates this write before deleting anything",
            bucket, key,
        )


def _with_signature_retry(client, build, max_attempts: int, backoff_base: float):
    """Retry an S3 call on a transient gateway signature failure.

    Two things make this correct, and the first version had neither:

    - **The body is restored before each retry.** See :func:`_body_restorer`.
    - **Each retry runs on a freshly built client.** The fault is sticky per
      client: measured interleaved on one object with one credential, a client
      that had just failed went 0/4 while one built moments later went 4/4. So
      re-issuing on the same client cannot clear it — which is also why the
      2026-12-02 ingest incidents only recovered when Dagster retried the whole
      step, in a new process (clear #1833, #1848).

    Anything else — ``NoSuchKey``, ``AccessDenied``, ``InvalidAccessKeyId`` —
    raises on the first attempt, so a wrong secret fails fast and
    ``lake.read_json``'s NoSuchKey → None path is untouched.
    """
    # The client that serves calls. Replaced by a rebuild after a failure, so a
    # client that works is kept for later calls instead of rebuilt per attempt.
    current = {"client": client, "call": client._make_api_call}

    @functools.wraps(client._make_api_call)
    def _retrying(operation_name: str, api_params: Any = None, *args: Any, **kwargs: Any) -> Any:
        restore = _body_restorer(api_params)
        for attempt in range(1, max_attempts + 1):
            try:
                return current["call"](operation_name, api_params, *args, **kwargs)
            except ClientError as exc:
                last = attempt == max_attempts
                if not _is_transient_signature_error(exc):
                    raise
                if restore is None:
                    logger.warning(
                        "[S3] %s: not retried — its body cannot be replayed safely",
                        operation_name,
                    )
                    raise
                if last:
                    _report_empty_object(current["client"], api_params, operation_name)
                    raise
                wait = backoff_base * 2 ** (attempt - 1)
                logger.warning(
                    "[S3] %s: gateway rejected a signed request (%s), "
                    "rebuilding the client, retry %d/%d in %.2fs",
                    operation_name,
                    (exc.response.get("Error") or {}).get("Code") or "<no code>",
                    attempt, max_attempts, wait,
                )
                time.sleep(wait)
                restore()
                fresh = build()
                current["client"], current["call"] = fresh, fresh._make_api_call
        raise RuntimeError("unreachable: the retry loop exits by return or raise")

    # After @functools.wraps, which copies the wrapped callable's __dict__.
    setattr(_retrying, _RETRY_ATTR, True)
    return _retrying


def has_signature_retry(client) -> bool:
    """Whether ``client``'s operations go through :func:`_with_signature_retry`."""
    return getattr(getattr(client, "_make_api_call", None), _RETRY_ATTR, False)


def s3_client(*, max_attempts: int = _MAX_ATTEMPTS,
              backoff_base: float = _BACKOFF_BASE_SECONDS):
    """The pipeline's S3 client, built from the ``S3_*`` environment.

    ``max_attempts``/``backoff_base`` widen the retry for a caller whose single
    failure is fatal rather than per-record — see the constants above.
    """

    def build():
        return boto3.client(
            "s3",
            endpoint_url=os.environ["S3_ENDPOINT"],
            region_name=os.environ["S3_REGION"],
            aws_access_key_id=os.environ["S3_ACCESS_KEY_ID"],
            aws_secret_access_key=os.environ["S3_SECRET_ACCESS_KEY"],
            config=Config(
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )

    client = build()
    # Methods and paginators resolve ``self._make_api_call`` at call time, so
    # this covers every call site. `build` goes in because a retry has to run on
    # a NEW client — the fault is sticky per client (clear #1848). Private API —
    # `test_s3_signature_retry.py` fails if boto3 moves it.
    client._make_api_call = _with_signature_retry(
        client, build, max_attempts, backoff_base,
    )
    return client
