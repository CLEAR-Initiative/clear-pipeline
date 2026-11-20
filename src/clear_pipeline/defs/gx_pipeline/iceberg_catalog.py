"""The PyIceberg SQL catalog and warehouse shared by the pipeline's Iceberg tables.
Gold tables live in the `gold` namespace."""

import os

from pyiceberg.catalog import Catalog, load_catalog

from clear_pipeline.signals.config import settings

NAMESPACE = "gold"

_CHECKSUM_ENV = ("AWS_REQUEST_CHECKSUM_CALCULATION", "AWS_RESPONSE_CHECKSUM_VALIDATION")

# Seconds. Otherwise pyarrow's AWS SDK aborts a request that sends nothing
# for 3 s (curlCode 28), e.g. while reading table metadata.
S3_CONNECT_TIMEOUT_S = 10
S3_REQUEST_TIMEOUT_S = 30


def _require_checksums_when_required() -> None:
    # PyIceberg writes through pyarrow's AWS C++ SDK, which providers/s3.py's boto3
    # config doesn't reach. Any other mode sends UploadPart as aws-chunked, which
    # the S3 backend rejects (501). The SDK reads these variables per client.
    for name in _CHECKSUM_ENV:
        value = os.environ.setdefault(name, "WHEN_REQUIRED")
        if value.upper() != "WHEN_REQUIRED":
            raise RuntimeError(f"{name}={value!r}: the S3 backend needs WHEN_REQUIRED")


def catalog() -> Catalog:
    warehouse = settings.iceberg_warehouse or f"s3://{settings.s3_bucket}/gold-iceberg"
    properties: dict[str, str] = {
        "type": "sql",
        "uri": settings.iceberg_catalog_uri,
        "warehouse": warehouse,
    }
    if warehouse.startswith("s3://"):
        _require_checksums_when_required()
        properties |= {
            "s3.endpoint": settings.s3_endpoint,
            "s3.region": settings.s3_region,
            "s3.access-key-id": settings.s3_access_key_id,
            "s3.secret-access-key": settings.s3_secret_access_key,
            # The endpoint is always S3-compatible (MinIO, …), never AWS S3,
            # and those backends expect path-style addressing.
            "s3.path-style-access": "true",
            "s3.connect-timeout": str(S3_CONNECT_TIMEOUT_S),
            "s3.request-timeout": str(S3_REQUEST_TIMEOUT_S),
        }
    return load_catalog("gx_pipeline", **properties)


def ensure_namespace(cat: Catalog, namespace: str) -> None:
    if namespace not in [ns[0] for ns in cat.list_namespaces()]:
        cat.create_namespace(namespace)
