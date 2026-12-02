"""Partner-derived artifacts, read from the private S3 artifact store.

The analysis taxonomy, its output-schema registry and the situation question set
are generated from partner documents. They are **not** in this repository: it is
slated to go public, and the partner content — definitions and analytical
questions — may not go with it (clear #1806). They live under ``artifacts/`` in
the private bucket the pipeline already uses (``S3_BUCKET``), and are uploaded
per environment by ``scripts/upload_artifacts.py``.

Two sources, in this order:

- ``CLEAR_ARTIFACTS_DIR`` — a local directory, no S3 and no credentials. The
  test suite points it at ``tests/fixtures/artifacts`` (the real taxonomy
  *structure* with placeholder prose), and a developer with a real export can
  point it at that instead.
- ``s3://$S3_BUCKET/artifacts/<name>``, through :mod:`clear_pipeline.providers.s3`
  — so a transient ``SignatureDoesNotMatch`` from the gateway is retried rather
  than failing a run (clear #1833).

Cached per name for the life of the process: the Dagster code server is
long-lived and the taxonomy is ~590 KB read by fifteen modules. Fetched lazily
on first use, never at import, so starting the code server does not depend on
S3 being reachable.
"""

from __future__ import annotations

import json
import logging
import os
import time
from functools import lru_cache
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

#: Key prefix inside ``S3_BUCKET``.
ARTIFACT_PREFIX = "artifacts/"

#: Point this at a directory to read artifacts from disk instead of S3.
LOCAL_DIR_ENV = "CLEAR_ARTIFACTS_DIR"

#: How many times to rebuild the S3 client on a sticky signature rejection.
#: Each rebuild is an independent ~70-80% chance, so eight attempts leave a
#: failure probability well under one in ten thousand.
_S3_CLIENT_ATTEMPTS = 8
_S3_REBUILD_BACKOFF_SECONDS = 0.25

#: Every artifact the pipeline LOADS. The upload script and the fixture test
#: both read this, so a new artifact cannot be added to one and missed by the
#: other.
ARTIFACT_NAMES: tuple[str, ...] = (
    "taxonomy.json",
    "node_output_schemas.json",
    "analysis_questions_first_level.json",
)

#: Partner-derived files the pipeline does NOT load — reference material kept in
#: the store so untracking it does not lose it. The indicator lists are cited by
#: ADR-0009 and were the source the categorical axes in
#: `defs/knowledgebase/datapoints_schemas.py` were transcribed from; no code has
#: ever read them. They are uploaded, never fetched, and so have no fixture.
REFERENCE_NAMES: tuple[str, ...] = (
    "indicators_complete.csv",
    "indicators_constrained.csv",
)


def s3_key(name: str) -> str:
    """The artifact's key inside ``S3_BUCKET``."""
    return f"{ARTIFACT_PREFIX}{name}"


def local_dir() -> Path | None:
    """The ``CLEAR_ARTIFACTS_DIR`` override, if set."""
    raw = os.environ.get(LOCAL_DIR_ENV)
    return Path(raw) if raw else None


def _read_local(directory: Path, name: str) -> bytes:
    path = directory / name
    if not path.is_file():
        raise FileNotFoundError(
            f"{LOCAL_DIR_ENV}={directory} has no {name!r}. Expected "
            f"{path} — see scripts/upload_artifacts.py for the artifact set."
        )
    return path.read_bytes()


def _read_s3(name: str) -> bytes:
    # Imported here, not at module scope: `providers/__init__.py` pulls the LLM
    # SDKs eagerly, and this module is imported by pure, dependency-light code.
    from botocore.exceptions import ClientError

    from clear_pipeline.providers.s3 import _is_transient_signature_error, s3_client

    bucket = os.environ.get("S3_BUCKET")
    if not bucket:
        raise RuntimeError(
            f"loading artifact {name!r} needs S3_BUCKET, or {LOCAL_DIR_ENV} "
            f"pointing at a local copy."
        )
    key = s3_key(name)
    # Retry by REBUILDING the client, not by re-issuing on it.
    #
    # The RGW behind S3_ENDPOINT rejects ~20-30% of freshly built clients with
    # SignatureDoesNotMatch, and the condition is sticky: measured on
    # 2026-12-02, a client that failed went on failing 4/4 while a client built
    # a moment later succeeded 4/4, interleaved so the two share the same time
    # window. So `providers.s3`'s in-call retry cannot clear it — which is also
    # why the 2026-12-02 ingest incidents only recovered when Dagster retried
    # the whole step, i.e. in a new process with a new client (clear #1833).
    #
    # Hence max_attempts=1 per client: re-issuing is known not to help, and
    # waiting out its backoff first would only delay the rebuild that does.
    last: ClientError | None = None
    for attempt in range(1, _S3_CLIENT_ATTEMPTS + 1):
        try:
            return s3_client(max_attempts=1).get_object(Bucket=bucket, Key=key)["Body"].read()
        except ClientError as exc:
            code = ((getattr(exc, "response", None) or {}).get("Error") or {}).get("Code")
            if code in ("NoSuchKey", "404"):
                raise FileNotFoundError(
                    f"s3://{bucket}/{key} is missing. Upload this environment's "
                    f"artifacts with scripts/upload_artifacts.py (clear #1806)."
                ) from exc
            if not _is_transient_signature_error(exc) or attempt == _S3_CLIENT_ATTEMPTS:
                raise
            last = exc
            logger.warning(
                "[artifacts] %s: %s on a fresh client, rebuilding (%d/%d)",
                name, code or "<no code>", attempt, _S3_CLIENT_ATTEMPTS,
            )
            time.sleep(_S3_REBUILD_BACKOFF_SECONDS)
    raise last or RuntimeError("unreachable")


@lru_cache(maxsize=None)
def load_json(name: str) -> Any:
    """The artifact ``name``, parsed. Cached for the process."""
    directory = local_dir()
    raw = _read_local(directory, name) if directory else _read_s3(name)
    return json.loads(raw)


def clear_cache() -> None:
    """Forget every loaded artifact — for tests that switch source."""
    load_json.cache_clear()
