"""Displacement-flows assets for IOM DTM flash alerts.
Not the DTM API source, which is `providers/iom_dtm.py`."""

from clear_pipeline.defs.signals import lake
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver.flow_answer import Bulletin

SILVER_PREFIX = "silver/iom_dtm_flash_alerts/"


def load_bulletins(s3, bucket: str) -> list[Bulletin]:
    """Every `silver/iom_dtm_flash_alerts/<day>/<externalId>.json`."""
    keys = [k for k in lake.list_keys(s3, bucket, SILVER_PREFIX) if k.endswith(".json")]
    return [Bulletin.from_silver(lake.read_json(s3, bucket, k)) for k in keys]
