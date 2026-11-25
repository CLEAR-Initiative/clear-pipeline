import json
from datetime import date

import dagster as dg
from pyiceberg.schema import Schema
from pyiceberg.types import DateType, ListType, LongType, NestedField, StringType, StructType

from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver import extracted_flow_store
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver.extracted_flow_store import (
    ExtractedFlowList,
)
from clear_pipeline.defs.iceberg_catalog import ensure_table, overwrite
from clear_pipeline.defs.signals import lake
from clear_pipeline.signals.config import settings


def normalize_name(name: str) -> str:
    return " ".join(name.replace("’", "'").lower().split())


def flow_key(external_id: str, origins: list[str], destinations: list[str], unit: str) -> str:
    def names(places: list[str]) -> str:
        return json.dumps(sorted({normalize_name(p) for p in places}), ensure_ascii=False)

    return f"{external_id}|o={names(origins)}|d={names(destinations)}|u={unit}"


def _places(names: list[str]) -> list[dict]:
    return [{"location_name_raw": n} for n in names]


def to_rows(external_id: str, extracted: ExtractedFlowList) -> list[dict]:
    """One row per extracted flow; a child takes its parent's origins and dates, and a percentage
    becomes a figure of its parent."""
    rows: list[dict] = []
    origins_by_row: list[list[str]] = []
    for f in extracted.flows:
        parent = rows[f.parent - 1] if f.parent else None
        origins = f.origins or (origins_by_row[f.parent - 1] if parent else [])
        origins_by_row.append(origins)
        rows.append({
            "value": f.figure if f.figure is not None else round(parent["value"] * f.percentage / 100),
            "unit_type": f.unit,
            "value_qualifier": f.qualifier or "estimate",
            "start_date": parent["start_date"] if parent else date.fromisoformat(f.start),
            "end_date": parent["end_date"] if parent else date.fromisoformat(f.end),
            "origin_locations": _places(origins),
            "destination_locations": _places(f.destinations),
            "flow_key": flow_key(external_id, origins, f.destinations, f.unit),
            "parent_flow_key": parent["flow_key"] if parent else None,
        })
    return rows


def _place_list(field_id: int, name: str) -> NestedField:
    place = StructType(NestedField(field_id + 2, "location_name_raw", StringType(), required=False))
    return NestedField(field_id, name, ListType(field_id + 1, place, element_required=False), required=False)


SCHEMA = Schema(
    NestedField(1, "flow_key", StringType(), required=False),
    NestedField(2, "parent_flow_key", StringType(), required=False),
    NestedField(3, "value", LongType(), required=False),
    NestedField(4, "unit_type", StringType(), required=False),
    NestedField(5, "value_qualifier", StringType(), required=False),
    NestedField(6, "start_date", DateType(), required=False),
    NestedField(7, "end_date", DateType(), required=False),
    _place_list(8, "origin_locations"),
    _place_list(11, "destination_locations"),
)


@dg.asset(group_name="displacement_flows")
def iom_dtm_flash_alerts_displacement_flows_silver() -> dg.MaterializeResult:
    """Displacement flows of every saved IOM DTM flash alert answer, rebuilt in full; no LLM call."""
    rows = [
        row
        for saved in extracted_flow_store.read_all(lake.s3_client(), settings.s3_bucket)
        for row in to_rows(saved.external_id, saved)
    ]
    overwrite(ensure_table("silver", "iom_dtm_flash_alerts_displacement_flows", SCHEMA), rows)
    return dg.MaterializeResult(metadata={"rows": len(rows)})
