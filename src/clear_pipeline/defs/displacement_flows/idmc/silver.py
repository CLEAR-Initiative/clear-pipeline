from datetime import date

import dagster as dg

from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts.silver import stamp_rows
from clear_pipeline.defs.displacement_flows.schemas import SCHEMA, LocationList
from clear_pipeline.defs.gx_pipeline.signal_ids import mint
from clear_pipeline.defs.iceberg_catalog import ensure_table, overwrite
from clear_pipeline.defs.signals import lake
from clear_pipeline.providers.idmc import ID_PREFIX, _parse_coordinate
from clear_pipeline.signals.config import settings

RAW_PREFIX = f"raw/{settings.idmc_source_name}/"
# IDU's qualifier words in value_qualifier's terms.
QUALIFIERS = {"approximately": "approximately", "more than or equal to": "at_least", "total": "estimate"}
# IDU's accuracy words in location_accuracy's terms.
ACCURACIES = {
    "Country/territory (AM0)": "Country",
    "State/Region/Province (ADM1)": "Admin1",
    "District/Zone/Department (ADM2)": "Admin2",
    "County/City/town/Village/Woreda (ADM3)": "Admin3",
    "Point": "Exact",
}
_PLACE_LISTS = {"Origin": LocationList.ORIGIN, "Destination": LocationList.DESTINATION}
_PLACE_COLUMNS = ("locations_type", "locations_name", "locations_coordinates", "locations_accuracy")


def places(raw: dict) -> dict[str, list[dict]]:
    """IDU's `;`-separated place columns paired up and sorted into origins and destinations;
    raises ValueError when their counts differ."""
    lists: dict[str, list[dict]] = {side: [] for side in LocationList}
    for kind, name, coordinates, accuracy in zip(*((raw[c] or "").split(";") for c in _PLACE_COLUMNS), strict=True):
        lat, lon = _parse_coordinate(coordinates) or (None, None)
        lists[_PLACE_LISTS[kind.strip()]].append({
            "location_name_raw": name.strip(),
            "country_iso3": raw["iso3"],
            "location_accuracy": ACCURACIES[accuracy.strip()],
            "lat": lat,
            "lon": lon,
        })
    return lists


def convert_idu_record_to_silver_row(record: dict) -> dict:
    """One flow row from one IDU revision as gx stored it: its parsed fields, and IDU's row under `raw`."""
    raw = record["raw"]
    external_id = f"{ID_PREFIX}{record['idu_id']}"
    return {
        "flow_id": external_id,
        "value": raw["figure"],
        # IDU counts displacements; the flows count them as people.
        "unit_type": "people",
        "value_people": raw["figure"],
        "value_qualifier": QUALIFIERS[raw["qualifier"]],
        "start_date": date.fromisoformat(raw["displacement_start_date"]),
        "start_date_accuracy": "Day",
        "end_date": date.fromisoformat(raw["displacement_end_date"]),
        "end_date_accuracy": "Day",
        **places(raw),
        "uses_latest_extractor": True,
        "signal_id": mint(external_id, ID_PREFIX),
        # IDU's standard_popup_text, HTML stripped by gx.
        "relevant_text": record["description"],
        "source_provider": settings.idmc_source_name,
        "recording_date": date.fromisoformat(raw["created_at"][:10]),
        # No extractor: the revision's hash keeps each revision a row of its own.
        "extractor_version": record["content_hash"],
        "measure_kind": "flow",
        "movement_type": "displacement",
        "population_type": "IDP",
        "aggregation_level": "total",
        "displacement_scope": "internal",
        "country_raw": raw["country"],
        "signal_series": str(raw["event_id"]) if raw["event_id"] is not None else None,
        "role": raw["role"],
    }


@dg.asset(group_name="displacement_flows", deps=["idmc_bronze"])
def idmc_displacement_flows_silver() -> dg.MaterializeResult:
    """Displacement flows of every stored IDMC IDU revision, rebuilt in full; no LLM call."""
    s3 = lake.s3_client()
    keys = [k for k in lake.list_keys(s3, settings.s3_bucket, RAW_PREFIX) if not k.endswith(".meta.json")]
    converted = (convert_idu_record_to_silver_row(lake.read_json(s3, settings.s3_bucket, k)) for k in keys)
    # A revision can be stored twice: as <id>/<hash>.json, and as <id>.json from polls that kept no revision folder.
    rows = list({(r["flow_id"], r["extractor_version"]): r for r in converted}.values())
    table = ensure_table("silver", "idmc_displacement_flows", SCHEMA)
    overwrite(table, stamp_rows(table, rows))
    return dg.MaterializeResult(metadata={"rows": len(rows)})
