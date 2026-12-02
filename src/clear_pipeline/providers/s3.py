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

# The default is short because most callers sit in per-record loops, where a
# failing record must not stall a batch of 80: 3 attempts add ≤ 1.5s.
#
# A caller for whom one failure is fatal rather than per-record passes a wider
# budget to `s3_client`. The artifact loader does — a blip observed on
# 2026-12-02 outlasted 1.5s and cleared within ~5s, and it fetches once per
# process, so exhausting the retry there fails an entire analysis run rather
# than one record (clear #1806).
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


def _with_signature_retry(call, *, max_attempts: int = _MAX_ATTEMPTS,
                          backoff_base: float = _BACKOFF_BASE_SECONDS):
    """Retry an S3 call on a transient gateway signature failure.

    Anything else — ``NoSuchKey``, ``AccessDenied``, ``InvalidAccessKeyId`` —
    raises on the first attempt, so a wrong secret fails fast and
    ``lake.read_json``'s NoSuchKey → None path is untouched. Each attempt
    re-enters botocore, so the request is signed afresh.
    """

    @functools.wraps(call)
    def _retrying(*args: Any, **kwargs: Any) -> Any:
        for attempt in range(1, max_attempts + 1):
            try:
                return call(*args, **kwargs)
            except ClientError as exc:
                if attempt == max_attempts or not _is_transient_signature_error(exc):
                    raise
                wait = backoff_base * 2 ** (attempt - 1)
                logger.warning(
                    "[S3] %s: gateway rejected a signed request (%s), retry %d/%d in %.2fs",
                    args[0] if args else "operation",
                    (exc.response.get("Error") or {}).get("Code") or "<no code>",
                    attempt,
                    max_attempts,
                    wait,
                )
                time.sleep(wait)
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

    ``max_attempts``/``backoff_base`` widen the signature retry for a caller
    whose single failure is fatal rather than per-record — see the constants.
    """
    client = boto3.client(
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
    # Methods and paginators resolve ``self._make_api_call`` at call time, so
    # this covers every call site. Private API — `test_s3_signature_retry.py`
    # fails if boto3 moves it.
    client._make_api_call = _with_signature_retry(
        client._make_api_call, max_attempts=max_attempts, backoff_base=backoff_base,
    )
    return client
