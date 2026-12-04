"""The most up-to-date displacement items, as an SCD Type 1 table."""

import dagster as dg
import polars as pl

from clear_pipeline.defs.displacement_flows.schemas import GOLD_SCHEMA
from clear_pipeline.defs.iceberg_catalog import catalog, ensure_table, overwrite


@dg.asset(group_name="displacement_flows", deps=["displacement_flows_silver"])
def displacement_flows_gold() -> dg.MaterializeResult:
    """Every source's flows, SCD Type 1: rebuilt in full, no history."""
    series = ["source_provider", "signal_series"]
    kept = (
        catalog().load_table("silver.displacement_flows").to_polars()
        .filter(pl.col("is_latest"))
        .select(f.name for f in GOLD_SCHEMA.fields)
        .collect()
    )
    overwrite(ensure_table("gold", "displacement_flows", GOLD_SCHEMA), kept.to_dicts())
    return dg.MaterializeResult(metadata={"rows": kept.height, "series": kept.n_unique(subset=series)})
