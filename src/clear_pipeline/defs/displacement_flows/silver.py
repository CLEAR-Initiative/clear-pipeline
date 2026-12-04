"""Every source's displacement flows in one table."""

import dagster as dg

from clear_pipeline.defs.displacement_flows.schemas import SCHEMA
from clear_pipeline.defs.iceberg_catalog import catalog, ensure_table, overwrite

# Each per-source asset and the table it writes.
SOURCE_TABLES = {
    "iom_dtm_flash_alerts_displacement_flows_silver": "silver.iom_dtm_flash_alerts_displacement_flows",
    "idmc_displacement_flows_silver": "silver.idmc_displacement_flows",
}


@dg.asset(group_name="displacement_flows", deps=list(SOURCE_TABLES))
def displacement_flows_silver() -> dg.MaterializeResult:
    """Every source table's displacement flows in one table, rebuilt in full."""
    rows = [r for name in SOURCE_TABLES.values() for r in catalog().load_table(name).scan().to_arrow().to_pylist()]
    table = ensure_table("silver", "displacement_flows", SCHEMA)
    overwrite(table, rows)
    return dg.MaterializeResult(metadata={"rows": len(rows)})
