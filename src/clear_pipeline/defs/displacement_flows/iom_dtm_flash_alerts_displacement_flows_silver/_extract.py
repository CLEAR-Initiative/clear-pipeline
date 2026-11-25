"""Reads IOM DTM Flash Alerts from S3 silver.
Not the DTM API source, which is `providers/iom_dtm.py`."""

from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver.extracted_flow import (
    FlashAlert,
)
from clear_pipeline.defs.signals import lake

S3_PREFIX = "silver/iom_dtm_flash_alerts/"


def load_flash_alerts(s3, bucket: str) -> list[FlashAlert]:
    keys = [k for k in lake.list_keys(s3, bucket, S3_PREFIX) if k.endswith(".json")]
    return [FlashAlert.from_dict(lake.read_json(s3, bucket, k)) for k in keys]
