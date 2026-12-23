import json
import mimetypes
import re
from pathlib import PurePosixPath

from botocore.exceptions import ClientError

from clear_pipeline.providers.s3 import s3_client

__all__ = ["s3_client", "raw_key", "sidecar_key", "quarantine_prefix", "quarantine_key", "write_raw", "write_json", "read_json", "list_keys",
           "files_prefix", "is_file_key", "write_file", "copy_files", "delete_record"]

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


def quarantine_prefix(source: str) -> str:
    return f"quarantine/{source}/"


def quarantine_key(raw_key: str) -> str:
    return raw_key.replace("raw/", "quarantine/", 1)


def files_prefix(record_key: str) -> str:
    return f"{record_key.rsplit('.', 1)[0]}{_FILES_DIR}"


def is_file_key(key: str) -> bool:
    return _FILES_DIR in key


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


def write_file(
    s3, bucket: str, record_key: str, content: bytes, *, sha256: str, filename: str | None, content_type: str, meta: dict,
) -> None:
    ext = PurePosixPath(filename or "").suffix[1:].lower()
    if not _SAFE_EXT.fullmatch(ext):
        ext = (mimetypes.guess_extension(content_type) or ".bin")[1:]
    key = f"{files_prefix(record_key)}{sha256}.{ext}"
    write_raw(s3, bucket, key, content, content_type)
    write_json(s3, bucket, sidecar_key(key), {
        "filename": filename, "contentType": content_type, "size": len(content), "sha256": sha256, **meta,
    })


def copy_files(s3, bucket: str, record_key: str, to_record_key: str) -> dict[str, Exception]:
    failures: dict[str, Exception] = {}
    source, target = files_prefix(record_key), files_prefix(to_record_key)
    for key in list_keys(s3, bucket, source):
        try:
            s3.copy_object(
                Bucket=bucket, Key=f"{target}{key.removeprefix(source)}", CopySource={"Bucket": bucket, "Key": key},
            )
        except Exception as e:
            failures[key] = e
    return failures


def delete(s3, bucket: str, key: str) -> None:
    s3.delete_object(Bucket=bucket, Key=key)


def delete_record(s3, bucket: str, record_key: str) -> None:
    for key in (*list_keys(s3, bucket, files_prefix(record_key)), sidecar_key(record_key), record_key):
        delete(s3, bucket, key)


def list_objects(s3, bucket: str, prefix: str) -> list[dict]:
    paginator = s3.get_paginator("list_objects_v2")
    return [obj for page in paginator.paginate(Bucket=bucket, Prefix=prefix) for obj in page.get("Contents", [])]


def list_keys(s3, bucket: str, prefix: str) -> list[str]:
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return keys
