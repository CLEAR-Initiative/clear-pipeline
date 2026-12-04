from collections import defaultdict
from datetime import date, datetime

import dagster as dg

from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts.silver import stamp_rows
from clear_pipeline.defs.displacement_flows.schemas import SCHEMA, LocationList
from clear_pipeline.defs.gx_pipeline.signal_ids import mint
from clear_pipeline.defs.iceberg_catalog import ensure_table, overwrite
from clear_pipeline.defs.signals import lake
from clear_pipeline.providers.idmc import _ROLE_RECOMMENDED, ID_PREFIX, _parse_coordinate
from clear_pipeline.signals.config import settings

RAW_PREFIX = f"raw/{settings.idmc_source_name}/"
QUARANTINE_PREFIX = f"quarantine/{settings.idmc_source_name}/"
# IDU's qualifier words in value_qualifier's terms.
QUALIFIERS = {"approximately": "approximately", "more than or equal to": "at_least", "total": "estimate"}
# IDU's accuracy words in location_accuracy's terms.
ACCURACIES = {
    "Country/territory (AM0)": "Country",
    "State/Region/Province (ADM1)": "Admin1",
    "District/Zone/Department (ADM2)": "Admin2",
    "County/City/town/Village/Woreda (ADM3)": "Admin3",
    # Older IDUs' word for a town, not Sudan's admin-2 locality.
    "Locality": "Admin3",
    "Point": "Exact",
}
_PLACE_LISTS = {
    "Origin": (LocationList.ORIGIN,),
    "Destination": (LocationList.DESTINATION,),
    "Origin and destination": (LocationList.ORIGIN, LocationList.DESTINATION),
}
_PLACE_COLUMNS = ("locations_type", "locations_name", "locations_coordinates", "locations_accuracy")


def places(raw: dict) -> dict[str, list[dict]]:
    """IDU's `;`-separated place columns paired up and sorted into origins and destinations;
    raises ValueError when their counts differ."""
    lists: dict[str, list[dict]] = {side: [] for side in LocationList}
    for kind, name, coordinates, accuracy in zip(*((raw[c] or "").split(";") for c in _PLACE_COLUMNS), strict=True):
        lat, lon = _parse_coordinate(coordinates) or (None, None)
        place = {
            "location_name_raw": name.strip(),
            "country_iso3": raw["iso3"],
            "location_accuracy": ACCURACIES[accuracy.strip()],
            "lat": lat,
            "lon": lon,
        }
        for side in _PLACE_LISTS[kind.strip()]:
            lists[side].append(place)
    return lists


def stored_revisions(s3) -> list[tuple[datetime, dict]]:
    """Every IDU revision in raw/idmc/ that gx didn't quarantine, with the time S3 stored it."""
    # gx quarantines a copy, under the raw key with quarantine/ in place of raw/.
    quarantined = {k.replace("quarantine/", "raw/", 1) for k in lake.list_keys(s3, settings.s3_bucket, QUARANTINE_PREFIX)}
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=settings.s3_bucket, Prefix=RAW_PREFIX)
    objects = [
        o for page in pages for o in page.get("Contents", [])
        if not o["Key"].endswith(".meta.json") and o["Key"] not in quarantined
    ]
    # read_json is None only for a key deleted since the listing: it is no longer stored.
    return [(o["LastModified"], doc) for o in objects if (doc := lake.read_json(s3, settings.s3_bucket, o["Key"])) is not None]


def latest_revisions(stored: list[tuple[datetime, dict]]) -> set[tuple[str, str]]:
    """(idu_id, content_hash) of the revisions IDMC counts: each IDU's last stored revision, then per event_id
    its Recommended figures, or without one the latest created_at of each (coordinates, types) pair."""
    # IDMC edits an IDU in place and keeps its created_at, so only the storing order tells revisions apart.
    # Two revisions stored at the same time are told apart by content_hash: arbitrary, but the same every run.
    newest = {r["idu_id"]: r for _, r in sorted(stored, key=lambda s: (s[0], s[1]["content_hash"]))}
    events: dict[int, list[dict]] = defaultdict(list)
    for r in newest.values():
        if r["raw"]["event_id"] is not None:
            events[r["raw"]["event_id"]].append(r)
    kept: list[dict] = []
    for idus in events.values():
        recommended = [r for r in idus if r["raw"]["role"] == _ROLE_RECOMMENDED]
        if recommended:
            kept += recommended
            continue
        pairs: dict[tuple[str, str], list[dict]] = defaultdict(list)
        for r in idus:
            pairs[(r["raw"]["locations_coordinates"], r["raw"]["locations_type"])].append(r)
        for same_places in pairs.values():
            last = max(datetime.fromisoformat(r["raw"]["created_at"]) for r in same_places)
            kept += [r for r in same_places if datetime.fromisoformat(r["raw"]["created_at"]) == last]
    return {(r["idu_id"], r["content_hash"]) for r in kept}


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
    }


@dg.asset(group_name="displacement_flows", deps=["idmc_bronze"])
def idmc_displacement_flows_silver() -> dg.MaterializeResult:
    """Displacement flows of every stored IDMC IDU revision, rebuilt in full; no LLM call."""
    stored = stored_revisions(lake.s3_client())
    latest = latest_revisions(stored)
    converted = (
        {**convert_idu_record_to_silver_row(r), "is_latest": (r["idu_id"], r["content_hash"]) in latest}
        for _, r in stored
    )
    # A revision can be stored twice: as <id>/<hash>.json, and as <id>.json from polls that kept no revision folder.
    rows = list({(r["flow_id"], r["extractor_version"]): r for r in converted}.values())
    table = ensure_table("silver", "idmc_displacement_flows", SCHEMA)
    overwrite(table, stamp_rows(table, rows))
    return dg.MaterializeResult(metadata={"rows": len(rows), "latest": sum(r["is_latest"] for r in rows)})
