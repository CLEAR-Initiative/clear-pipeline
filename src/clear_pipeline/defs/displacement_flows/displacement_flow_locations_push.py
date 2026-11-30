"""Gold's flow places, in the shape clear-api receives."""

import dagster as dg

from clear_pipeline.defs.displacement_flows.schemas import FLOW_LOCATIONS_PUSH_SCHEMA
from clear_pipeline.defs.iceberg_catalog import catalog, ensure_table, overwrite


@dg.asset(group_name="displacement_flows", deps=["displacement_flows_gold"])
def displacement_flow_locations_push() -> dg.MaterializeResult:
    """One row per flow, role and place, the link clear-api keys to its locations table:
    a flow is one figure with any number of origins and destinations."""
    locations = (
        catalog().load_table("gold.displacement_flows").to_polars()
        .select("flow_id", origin="origin_locations", destination="destination_locations")
        .unpivot(index="flow_id", variable_name="role", value_name="place")
        .explode("place").unnest("place").drop_nulls("location_name_raw").unique()
        .collect()
    )
    overwrite(ensure_table("push", "displacement_flow_locations", FLOW_LOCATIONS_PUSH_SCHEMA), locations.to_dicts())
    return dg.MaterializeResult(metadata={"rows": locations.height})
