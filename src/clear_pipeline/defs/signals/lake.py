"""S3 data-lake helpers. The lake stores blobs, JSON objects and Iceberg tables."""

import json

from botocore.exceptions import ClientError

from clear_pipeline.providers.s3 import s3_client  # re-exported for the assets

__all__ = ["s3_client", "raw_key", "sidecar_key", "write_raw", "write_json", "read_json", "list_keys"]


def raw_key(
    source: str, published_at: str, external_id: str, *, layer: str = "raw", revision: str | None = None,
    ext: str = "json",
) -> str:
    """``<layer>/<source>/<YYYY-MM-DD of published_at>/<external_id>.<ext>``, slashes in ids
    escaped; with ``revision``, ``…/<external_id>/<revision>.<ext>``."""
    day = (published_at or "")[:10] or "unknown"
    safe = external_id.replace("/", "_")
    # One immutable key per revision: a row's rawS3Key keeps naming the payload
    # clear-api holds while a newer revision is on its way there.
    if revision:
        return f"{layer}/{source}/{day}/{safe}/{revision.replace('/', '_')}.{ext}"
    return f"{layer}/{source}/{day}/{safe}.{ext}"


def sidecar_key(key: str) -> str:
    """The metadata JSON stored next to a blob: ``…/<id>.meta.json``."""
    return f"{key.rsplit('.', 1)[0]}.meta.json"


def write_raw(s3, bucket: str, key: str, body: bytes, content_type: str = "application/json") -> None:
    """Write ``body`` to ``key``, overwriting any existing object."""
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)


def write_json(s3, bucket: str, key: str, payload: object) -> None:
    """Write ``payload`` as JSON to ``key``, overwriting any existing object.
    Values JSON can't encode (dates, …) are written with ``str()``."""
    s3.put_object(
        Bucket=bucket, Key=key, Body=json.dumps(payload, default=str).encode("utf-8"),
        ContentType="application/json",
    )


def read_json(s3, bucket: str, key: str) -> dict | None:
    """Read one JSON object back, or None if the key doesn't exist."""
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise
    return json.loads(body)


def list_keys(s3, bucket: str, prefix: str) -> list[str]:
    """Every key under ``prefix``, across all pages."""
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return keys
