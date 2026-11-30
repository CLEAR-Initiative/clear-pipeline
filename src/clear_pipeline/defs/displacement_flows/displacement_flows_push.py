"""Gold's displacement flows, in the shape clear-api receives."""

import dagster as dg

from clear_pipeline.defs.displacement_flows.schemas import FLOWS_PUSH_SCHEMA
from clear_pipeline.defs.iceberg_catalog import catalog, ensure_table, overwrite


@dg.asset(group_name="displacement_flows", deps=["displacement_flow_locations_push"])
def displacement_flows_push() -> dg.MaterializeResult:
    """Gold without its place lists or uses_latest_extractor; the places are in push.displacement_flow_locations."""
    flows = (
        catalog().load_table("gold.displacement_flows").to_polars()
        .select(f.name for f in FLOWS_PUSH_SCHEMA.fields)
        .collect()
    )
    overwrite(ensure_table("push", "displacement_flows", FLOWS_PUSH_SCHEMA), flows.to_dicts())
    return dg.MaterializeResult(metadata={"rows": flows.height})
