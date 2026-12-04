import json
import re
from datetime import UTC, date, datetime
from operator import itemgetter

import dagster as dg
from pyiceberg.table import Table

from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts import extracted_flow_store
from clear_pipeline.defs.displacement_flows.schemas import SCHEMA, LocationList
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts.extracted_flow_store import (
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
_ACCURACY_RANK = {"Day": 0, "Month": 1, "Year": 2}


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
            for side in LocationList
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
    inherited: tuple[date | None, str | None] = (parent[f"{side}_date"], parent[f"{side}_date_accuracy"]) if parent else (None, None)
    if not stated:
        return inherited
    first, last, accuracy = stated_range(stated)
    # The parent's date is the more precise one when it lies inside the stated range at a finer accuracy.
    inherited_date, inherited_accuracy = inherited
    if (inherited_date and inherited_accuracy and first <= inherited_date <= last
            and _ACCURACY_RANK[inherited_accuracy] < _ACCURACY_RANK[accuracy]):
        return inherited
    return (last if side == "end" else first), accuracy


def convert_extracted_flows_to_silver_rows(extracted: SavedExtractedFlowList) -> list[dict]:
    """One row per extracted flow kept by `assign_flow_ids`; a child takes its parent's origins and any date it doesn't state
    more precisely, and a percentage becomes a figure of its parent when the parent has one in the same unit."""
    rows: list[dict] = []
    origins_by_row: list[list[str]] = []
    for f in extracted.flows:
        parent = rows[f.parent - 1] if f.parent else None
        origins = f.origins or (origins_by_row[f.parent - 1] if f.parent else [])
        origins_by_row.append(origins)
        start_date, start_accuracy = _date(f.start, parent, "start")
        end_date, end_accuracy = _date(f.end, parent, "end")
        if f.figure is not None:
            value, derivation = f.figure, None
        else:
            # check_extracted_flows rejects a flow with no figure unless it has a percentage and a parent.
            assert parent is not None and f.percentage is not None  # narrow for type-checkers
            if parent["value"] is None or parent["unit_type"] != f.unit:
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
            LocationList.ORIGIN: [{"location_name_raw": n} for n in origins],
            LocationList.DESTINATION: [{"location_name_raw": n} for n in f.destinations],
            "parent": parent,
            "relevant_text": f.quote,
            "gender": f.gender,
            "age_group": f.age_group,
            # Both sexes with no age band is everyone, so it adds up with other totals.
            "aggregation_level": "disaggregated" if f.gender in ("M", "F") or f.age_group else "total",
        })
    return assign_flow_ids(extracted.external_id, rows)


def mark_latest(rows: list[dict]) -> list[dict]:
    """`rows` with `is_latest` set on today's extractor rows from the newest flash alert of their series."""
    newest: dict[str, date] = {}
    for r in rows:
        if r["uses_latest_extractor"] and r["signal_series"] is not None:
            newest[r["signal_series"]] = max(newest.get(r["signal_series"], r["recording_date"]), r["recording_date"])
    return [
        {**r, "is_latest": r["uses_latest_extractor"] and r["recording_date"] == newest.get(r["signal_series"])}
        for r in rows
    ]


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
    assert primary is not None  # narrow for type-checkers: required=True raises instead
    rows: list[dict] = []
    parts_dropped: dict[str, int] = {}
    for saved, version, uses_latest_extractor in extracted_flow_store.read_all(lake.s3_client(), settings.s3_bucket, primary):
        converted = convert_extracted_flows_to_silver_rows(saved)
        # Only the current version's answers tell whether today's prompt still yields such parts.
        if uses_latest_extractor and len(converted) < len(saved.flows):
            # A flash alert saved before it had a signal id is named by its external id.
            parts_dropped[saved.signal_id or saved.external_id] = len(saved.flows) - len(converted)
        rows += [{
            **row,
            "uses_latest_extractor": uses_latest_extractor,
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
    overwrite(table, stamp_rows(table, mark_latest(rows)))
    return dg.MaterializeResult(metadata={"rows": len(rows), "parts_dropped": dg.MetadataValue.json(parts_dropped)})
