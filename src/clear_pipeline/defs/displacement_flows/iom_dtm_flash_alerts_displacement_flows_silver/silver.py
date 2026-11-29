import json
import re
from datetime import UTC, date, datetime
from operator import itemgetter

import dagster as dg
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import (
    BooleanType, DateType, DoubleType, ListType, LongType, NestedField, StringType, StructType, TimestamptzType,
)

from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver import extracted_flow_store
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver.extracted_flow_store import (
    SavedExtractedFlowList,
    stated_range,
)
from clear_pipeline.defs.iceberg_catalog import ensure_table, overwrite
from clear_pipeline.defs.signals import lake
from clear_pipeline.providers.llm import get_llm_environment_variable
from clear_pipeline.signals.config import settings

# A title's update number: "(Update 005)", "(13)", or a bare trailing "2".
_UPDATE_NUMBER = re.compile(r"\s*(\((Update\s*)?\d+\)|\d+)$")
# Everything before the series in a title ends with the alert's kind or a ":" or "," between places.
_BEFORE_SERIES = re.compile(r"[:,]|Flash Alert|Flash Report")

SCHEMA = Schema(
    NestedField(1, "flow_id", StringType(), required=False),
    NestedField(2, "parent_flow_id", StringType(), required=False),
    NestedField(3, "value", LongType(), required=False),
    NestedField(4, "unit_type", StringType(), required=False),
    NestedField(5, "value_qualifier", StringType(), required=False),
    NestedField(6, "start_date", DateType(), required=False),
    NestedField(7, "start_date_accuracy", StringType(), required=False),
    NestedField(8, "end_date", DateType(), required=False),
    NestedField(9, "end_date_accuracy", StringType(), required=False),
    # Each holds the places as written, e.g. [{"location_name_raw": "El Fasher"}, {"location_name_raw": "Tawila"}].
    NestedField(10, "origin_locations", ListType(11, StructType(
        NestedField(12, "location_name_raw", StringType(), required=False),
    ), element_required=False), required=False),
    NestedField(13, "destination_locations", ListType(14, StructType(
        NestedField(15, "location_name_raw", StringType(), required=False),
    ), element_required=False), required=False),
    NestedField(16, "is_latest", BooleanType(), required=False),
    NestedField(17, "signal_id", StringType(), required=False),
    NestedField(18, "relevant_text", StringType(), required=False),
    NestedField(19, "source_provider", StringType(), required=False),
    NestedField(20, "recording_date", DateType(), required=False),
    NestedField(21, "extractor_version", StringType(), required=False),
    NestedField(22, "measure_kind", StringType(), required=False),
    NestedField(23, "movement_type", StringType(), required=False),
    NestedField(24, "population_type", StringType(), required=False),
    NestedField(25, "report_id", StringType(), required=False),
    NestedField(26, "household_size", DoubleType(), required=False),
    NestedField(27, "gender", StringType(), required=False),
    NestedField(28, "age_group", StringType(), required=False),
    NestedField(29, "aggregation_level", StringType(), required=False),
    NestedField(32, "displacement_scope", StringType(), required=False),
    NestedField(33, "created_at", TimestamptzType(), required=False),
    NestedField(34, "updated_at", TimestamptzType(), required=False),
    NestedField(35, "value_people", LongType(), required=False),
    NestedField(36, "country_raw", StringType(), required=False),
    # Set only on a row computed from a percentage of its parent row.
    NestedField(37, "derivation", StructType(
        NestedField(38, "percentage", DoubleType(), required=False),
        NestedField(39, "base_figure", LongType(), required=False),
        NestedField(40, "base_unit", StringType(), required=False),
        NestedField(41, "base_quote", StringType(), required=False),
        NestedField(42, "rounding", StringType(), required=False),
    ), required=False),
    NestedField(43, "signal_series", StringType(), required=False),
)


def signal_series(title: str) -> str | None:
    """The state or region a flash alert's title follows, e.g. "North Darfur"; None for an all-Sudan overview."""
    if "Overview" in title:
        return None
    series = _BEFORE_SERIES.split(_UPDATE_NUMBER.sub("", title.strip()))[-1].strip()
    # Update 005 drops the comma of "Al Fasher, North Darfur".
    return series.removeprefix("Al Fasher ")


def assign_flow_ids(external_id: str, rows: list[dict]) -> list[dict]:
    """Set each row's `flow_id` and `parent_flow_id`; return the rows minus any child sharing its parent's
    `flow_id` (e.g. "among them, X were already displaced"), and raise ValueError when two others share one."""
    for row in rows:
        # Each side's place names, deduplicated and sorted, as JSON.
        origins, destinations = (
            json.dumps(sorted({p["location_name_raw"] for p in row[side]}), ensure_ascii=False)
            for side in ("origin_locations", "destination_locations")
        )
        row["flow_id"] = (
            f"{external_id}|o={origins}|d={destinations}"
            f"|u={row['unit_type']}|g={row['gender'] or ''}|a={row['age_group'] or ''}"
        )
    kept = [r for r in rows if not (r["parent"] and r["parent"]["flow_id"] == r["flow_id"])]
    quotes_by_id: dict[str, list[str]] = {}
    for row in kept:
        quotes_by_id.setdefault(row["flow_id"], []).append(row["relevant_text"])
    # Deliberately fails the run instead of quarantining at extraction: these assets run only by hand,
    # so a person sees the quotes and fixes the saved answer or the prompt.
    for flow_id, quotes in quotes_by_id.items():
        if len(quotes) > 1:
            listed = "\n".join(f'  - "{q}"' for q in quotes)
            raise ValueError(f'{external_id}: {len(quotes)} rows share flow_id "{flow_id}"\n{listed}')
    for row in kept:
        parent = row.pop("parent")
        row["parent_flow_id"] = parent["flow_id"] if parent else None
    return kept


def _date(stated: str | None, parent: dict | None, side: str) -> tuple[date | None, str | None]:
    inherited = (parent[f"{side}_date"], parent[f"{side}_date_accuracy"]) if parent else (None, None)
    if not stated:
        return inherited
    first, last, accuracy = stated_range(stated)
    # The parent's date is the more precise one when it lies inside the stated range.
    if inherited[0] and first <= inherited[0] <= last:
        return inherited
    return (last if side == "end" else first), accuracy


def convert_extracted_flows_to_silver_rows(extracted: SavedExtractedFlowList) -> list[dict]:
    """One row per extracted flow kept by `assign_flow_ids`; a child takes its parent's origins and any date it doesn't state
    more precisely, and a percentage becomes a figure of its parent when the parent has one in the same unit."""
    rows: list[dict] = []
    origins_by_row: list[list[str]] = []
    for f in extracted.flows:
        parent = rows[f.parent - 1] if f.parent else None
        origins = f.origins or (origins_by_row[f.parent - 1] if parent else [])
        origins_by_row.append(origins)
        start_date, start_accuracy = _date(f.start, parent, "start")
        end_date, end_accuracy = _date(f.end, parent, "end")
        if f.figure is not None:
            value, derivation = f.figure, None
        elif parent["value"] is None or parent["unit_type"] != f.unit:
            value, derivation = None, None
        else:
            # Halves round up; round() would send them to the even number.
            value = int(parent["value"] * f.percentage / 100 + 0.5)
            derivation = {
                "percentage": f.percentage,
                "base_figure": parent["value"],
                "base_unit": parent["unit_type"],
                "base_quote": parent["relevant_text"],
                "rounding": "half_up",
            }
        rows.append({
            "value": value,
            "derivation": derivation,
            # Households count value × household_size people, and household_size is null for flash alerts.
            "value_people": value if f.unit == "people" else None,
            "unit_type": f.unit,
            "value_qualifier": f.qualifier or "estimate",
            "start_date": start_date,
            "start_date_accuracy": start_accuracy,
            "end_date": end_date,
            "end_date_accuracy": end_accuracy,
            # One place struct per place name.
            "origin_locations": [{"location_name_raw": n} for n in origins],
            "destination_locations": [{"location_name_raw": n} for n in f.destinations],
            "parent": parent,
            "relevant_text": f.quote,
            "gender": f.gender,
            "age_group": f.age_group,
            # Both sexes with no age band is everyone, so it adds up with other totals.
            "aggregation_level": "disaggregated" if f.gender in ("M", "F") or f.age_group else "total",
        })
    return assign_flow_ids(extracted.external_id, rows)


def stamp_rows(table: Table, rows: list[dict]) -> list[dict]:
    """`rows` as the table will store them, each keeping the old row's `created_at`, and its `updated_at`
    unless another column changed; a new row is stamped now."""
    import pyarrow as pa  # lazy — keep the heavy arrow import out of module load

    key = itemgetter("flow_id", "extractor_version")
    old = {key(r): r for r in table.scan().to_arrow().to_pylist()}
    now = datetime.now(UTC)
    # Round-tripped through the schema so they compare equal to the rows read back.
    new = pa.Table.from_pylist(rows, schema=table.schema().as_arrow()).to_pylist()
    for row in new:
        before = old.get(key(row), {})
        unchanged = row == {**before, "created_at": None, "updated_at": None}
        row["created_at"] = before.get("created_at") or now
        row["updated_at"] = (before.get("updated_at") if unchanged else None) or now
    return new


@dg.asset(group_name="displacement_flows", deps=["iom_dtm_flash_alerts_displacement_flows_extracted"])
def iom_dtm_flash_alerts_displacement_flows_silver() -> dg.MaterializeResult:
    """Displacement flows of every saved IOM DTM flash alert answer, rebuilt in full; no LLM call."""
    primary = get_llm_environment_variable("extraction", "MODEL", required=True)
    rows: list[dict] = []
    parts_dropped: dict[str, int] = {}
    for saved, version, is_latest in extracted_flow_store.read_all(lake.s3_client(), settings.s3_bucket, primary):
        converted = convert_extracted_flows_to_silver_rows(saved)
        # Only the current version's answers tell whether today's prompt still yields such parts.
        if is_latest and len(converted) < len(saved.flows):
            parts_dropped[saved.signal_id] = len(saved.flows) - len(converted)
        rows += [{
            **row,
            "is_latest": is_latest,
            "signal_id": saved.signal_id,
            "country_raw": saved.country_name_raw,
            "signal_series": signal_series(saved.title),
            "source_provider": settings.iom_dtm_flash_alerts_source_name,
            "recording_date": date.fromisoformat(saved.published_at[:10]),
            "extractor_version": version,
            "measure_kind": "flow",
            "movement_type": "displacement",
            "population_type": "IDP",
            "displacement_scope": "internal",
            "report_id": None,
            "household_size": None,
        } for row in converted]
    table = ensure_table("silver", "iom_dtm_flash_alerts_displacement_flows", SCHEMA)
    overwrite(table, stamp_rows(table, rows))
    return dg.MaterializeResult(metadata={"rows": len(rows), "parts_dropped": dg.MetadataValue.json(parts_dropped)})
