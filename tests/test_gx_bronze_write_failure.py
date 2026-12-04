"""What gx bronze does when a record's S3 write fails (clear #1833).

On 2026-12-02 a `sudan_witness_bronze` run logged only ``failed to write a
record`` — no id, key or status. These pin what that incident needed: the
failure names the record, and the watermark is held so the next poll retries it.

The source declares no ``content_hash``, keeping the asset off the Iceberg sync
path — bronze's write loop is what is under test.
"""

from __future__ import annotations

import json
from unittest.mock import patch

import dagster as dg
import pytest
from botocore.exceptions import ClientError

from clear_pipeline.defs.gx_pipeline.factory import build_gx_source_assets

PUBLISHED_AT = "2026-12-02T07:00:00Z"


class SignatureRejectingS3:
    """Fails every PutObject the way the RGW did during the outage."""

    def __init__(self) -> None:
        self.attempts = 0

    def put_object(self, **_kwargs):
        self.attempts += 1
        raise ClientError(
            {"Error": {"Code": "SignatureDoesNotMatch",
                       "Message": "The request signature we calculated does not match"},
             "ResponseMetadata": {"HTTPStatusCode": 403}},
            "PutObject",
        )

    def get_object(self, **_kwargs):
        raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "Not Found"}}, "GetObject")


class OneRecordSource:
    """The minimum GXSource surface bronze touches."""

    source = "failsrc"
    id_prefix = "failsrc:"

    def __init__(self) -> None:
        self.watermark = None

    def poll(self, _since):
        return [{"id": "rec-1", "ts": PUBLISHED_AT, "title": "a record that cannot be written"}]

    def external_id(self, record):
        return record["id"]

    def published_at(self, record):
        return record["ts"]

    def raw_bytes(self, record):
        return json.dumps(record).encode("utf-8")

    def last_synced(self):
        return self.watermark

    def set_watermark(self, ts):
        self.watermark = ts


@pytest.fixture
def bronze_and_source():
    source = OneRecordSource()
    bronze = next(
        d for d in build_gx_source_assets(source)
        if isinstance(d, dg.AssetsDefinition)
        and any(k.to_user_string() == "failsrc_bronze" for k in d.keys)
    )
    return bronze, source


def _materialize(bronze, fake_s3, instance=None):
    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
    ):
        return dg.materialize([bronze], instance=instance)


def test_a_failed_write_holds_the_watermark(bronze_and_source) -> None:
    """Advancing here is what lost two Dataminr alerts in the sibling
    incident (clear #1821)."""
    bronze, source = bronze_and_source
    result = _materialize(bronze, SignatureRejectingS3())

    assert result.success  # one record's failure must not fail the asset
    assert source.watermark is None, "watermark advanced past a record that never landed"

    metadata = result.asset_materializations_for_node("failsrc_bronze")[0].metadata
    assert metadata["failed"].value == 1
    assert metadata["written"].value == 0


def test_the_failure_log_names_the_record(bronze_and_source) -> None:
    """Read via the run's event log — Dagster's log manager does not propagate
    to pytest's `caplog`."""
    bronze, _ = bronze_and_source
    with dg.instance_for_test() as instance:
        result = _materialize(bronze, SignatureRejectingS3(), instance=instance)
        messages = [
            entry.user_message
            for entry in instance.all_logs(result.run_id)
            if entry.user_message and "failed to write a record" in entry.user_message
        ]

    assert messages, "the per-record failure was not logged"
    message = messages[0]
    assert "external_id=rec-1" in message
    assert "key=raw/failsrc/2026-12-02/rec-1.json" in message
    assert "http_status=403" in message
