import json

from botocore.exceptions import ClientError

from clear_pipeline.providers.s3 import s3_client

__all__ = ["s3_client", "raw_key", "sidecar_key", "write_raw", "write_json", "read_json", "list_keys"]


def raw_key(
    source: str, published_at: str, external_id: str, *, layer: str = "raw", revision: str | None = None,
    ext: str = "json",
) -> str:
    day = (published_at or "")[:10] or "unknown"
    safe = external_id.replace("/", "_")
    if revision:
        return f"{layer}/{source}/{day}/{safe}/{revision.replace('/', '_')}.{ext}"
    return f"{layer}/{source}/{day}/{safe}.{ext}"


def sidecar_key(key: str) -> str:
    return f"{key.rsplit('.', 1)[0]}.meta.json"


def write_raw(s3, bucket: str, key: str, body: bytes, content_type: str = "application/json") -> None:
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)


def write_json(s3, bucket: str, key: str, payload: object) -> None:
    s3.put_object(
        Bucket=bucket, Key=key, Body=json.dumps(payload, default=str).encode("utf-8"),
        ContentType="application/json",
    )


def read_json(s3, bucket: str, key: str) -> dict | None:
    try:
        body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise
    return json.loads(body)


def read_raw(s3, bucket: str, key: str) -> bytes:
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def exists(s3, bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return False
        raise
    return True


def delete(s3, bucket: str, key: str) -> None:
    s3.delete_object(Bucket=bucket, Key=key)


def list_objects(s3, bucket: str, prefix: str) -> list[dict]:
    paginator = s3.get_paginator("list_objects_v2")
    return [obj for page in paginator.paginate(Bucket=bucket, Prefix=prefix) for obj in page.get("Contents", [])]


def list_keys(s3, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return keys
