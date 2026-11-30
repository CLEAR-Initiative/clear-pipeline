"""The job that runs every displacement flows asset, extraction to push."""

import dagster as dg

from clear_pipeline.defs.run_limits import max_runtime_tags

displacement_flows_job = dg.define_asset_job(
    name="displacement_flows_job",
    selection=dg.AssetSelection.groups("displacement_flows"),
    tags=max_runtime_tags(3600),
)
