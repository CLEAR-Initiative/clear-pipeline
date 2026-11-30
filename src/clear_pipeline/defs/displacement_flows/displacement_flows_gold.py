"""The most up-to-date displacement items, as an SCD Type 1 table."""

import dagster as dg
import polars as pl

from clear_pipeline.defs.displacement_flows.schemas import SCHEMA
from clear_pipeline.defs.iceberg_catalog import catalog, ensure_table, overwrite


@dg.asset(group_name="displacement_flows", deps=["displacement_flows_silver"])
def displacement_flows_gold() -> dg.MaterializeResult:
    """Every source's flows, SCD Type 1: rebuilt in full, no history."""
    series = ["source_provider", "signal_series"]
    kept = (
        catalog().load_table("silver.displacement_flows").to_polars()
        # Rows outside any series are dropped.
        .filter(pl.col("uses_latest_extractor"), pl.col("signal_series").is_not_null())
        .filter(pl.col("recording_date") == pl.col("recording_date").max().over(series))
        .collect()
    )
    overwrite(ensure_table("gold", "displacement_flows", SCHEMA), kept.to_dicts())
    return dg.MaterializeResult(metadata={"rows": kept.height, "series": kept.n_unique(subset=series)})
