import hashlib
import json
import mimetypes
import re
from pathlib import PurePosixPath

from botocore.exceptions import ClientError

from clear_pipeline.providers.s3 import s3_client

__all__ = ["s3_client", "raw_key", "sidecar_key", "write_raw", "write_json", "read_json", "list_keys"]

_FILES_DIR = "/files/"
_SAFE_EXT = re.compile(r"[a-z0-9]{1,10}")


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


def files_prefix(record_key: str) -> str:
    return f"{record_key.rsplit('.', 1)[0]}{_FILES_DIR}"


def is_file_key(key: str) -> bool:
    return _FILES_DIR in key


def file_key(record_key: str, content: bytes, filename: str | None, content_type: str) -> str:
    ext = PurePosixPath(filename or "").suffix[1:].lower()
    if not _SAFE_EXT.fullmatch(ext):
        ext = (mimetypes.guess_extension(content_type) or ".bin")[1:]
    return f"{files_prefix(record_key)}{hashlib.sha256(content).hexdigest()}.{ext}"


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


def copy(s3, bucket: str, key: str, to_key: str) -> None:
    s3.copy_object(Bucket=bucket, Key=to_key, CopySource={"Bucket": bucket, "Key": key})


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
