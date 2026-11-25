import io
import json
from datetime import date
from unittest.mock import patch

import dagster as dg
import pytest

from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver import _extract
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver._extract import FlashAlert, ExtractedFlowError, check_extracted_flows
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver.extracted_flow_store import ExtractedFlowList
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver.silver import (
    iom_dtm_flash_alerts_displacement_flows_silver,
)
from clear_pipeline.defs.iceberg_catalog import catalog
from clear_pipeline.signals.config import settings


class _FakeS3:
    def __init__(self, objects: dict[str, dict | bytes]):
        self.objects = {k: v if isinstance(v, bytes) else json.dumps(v).encode() for k, v in objects.items()}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[Key])}

    def get_paginator(self, _op):
        keys = list(self.objects)

        class _P:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k} for k in keys if k.startswith(Prefix)]}

        return _P()


def _silver(ext: str, day: str, title: str) -> dict:
    return {
        "externalId": ext, "id": f"sig-{ext}", "publishedAt": f"{day}T00:00:00Z",
        "title": title, "description": f"summary of {title}", "url": "https://x", "rawData": {},
    }


_OBJECTS = {
    "silver/iom_dtm_flash_alerts/2026-04-30/iom_dtm_flash_alert:64011.json":
        _silver("iom_dtm_flash_alert:64011", "2026-04-30", "Al Fasher (Update 14)"),
    "silver/iom_dtm_flash_alerts/2026-05-12/iom_dtm_flash_alert:64351.json":
        _silver("iom_dtm_flash_alert:64351", "2026-05-12", "Kadugli (Update 3)"),
    # Not a flash alert: another source and a non-JSON key are ignored.
    "silver/inso/2026-05-12/inso:1.json": _silver("inso:1", "2026-05-12", "INSO"),
    "silver/iom_dtm_flash_alerts/2026-05-12/notes.txt": b"x",
}


def test_flash_alert_from_dict_maps_fields():
    alert = FlashAlert.from_dict(_silver("iom_dtm_flash_alert:64011", "2026-04-30", "T"))
    assert alert == FlashAlert(
        external_id="iom_dtm_flash_alert:64011", signal_id="sig-iom_dtm_flash_alert:64011",
        published_at="2026-04-30T00:00:00Z", title="T", text="summary of T",
    )


def test_flash_alert_from_dict_without_id_has_no_signal_id():
    doc = _silver("iom_dtm_flash_alert:1", "2024-01-04", "T")
    del doc["id"]
    assert FlashAlert.from_dict(doc).signal_id is None


def test_load_flash_alerts_skips_other_sources_and_non_json():
    got = _extract.load_flash_alerts(_FakeS3(_OBJECTS), "b")
    assert sorted(alert.external_id for alert in got) == ["iom_dtm_flash_alert:64011", "iom_dtm_flash_alert:64351"]


_Q_TOTAL = (
    "Between 26 October 2025 and 1 March 2026, an estimated 138,194 individuals (30,159 households)"
    " were displaced from Al Fasher town and surrounding villages."
)
_Q_SPLIT = (
    "Of the total individuals displaced from Al Fasher since October 2025, the majority (66%) remain"
    " within North Darfur state, with approximately 66,169 IDPs within Al Fasher locality and"
    " approximately 11,491 IDPs in Tawila locality."
)
_AL_FASHER_14 = FlashAlert(
    external_id="iom_dtm_flash_alert:64011", signal_id="sig", published_at="2026-04-30T00:00:00Z",
    title="DTM Focused Flash Alert: Al Fasher, North Darfur (Update 14)",
    text=f"{_Q_TOTAL}\n{_Q_SPLIT.replace(' remain', chr(0xA0) + 'remain')}",
)


def _flows(*overrides: dict) -> ExtractedFlowList:
    flows = [
        {"quote": _Q_TOTAL, "figure": 138194, "unit": "people", "qualifier": "estimate",
         "origins": ["Al Fasher town and surrounding villages"], "start": "2025-10-26", "end": "2026-03-01"},
        {"quote": _Q_TOTAL, "figure": 30159, "unit": "households", "qualifier": "estimate",
         "origins": ["Al Fasher town and surrounding villages"], "start": "2025-10-26", "end": "2026-03-01"},
        {"quote": _Q_SPLIT, "percentage": 66, "unit": "people", "destinations": ["North Darfur state"],
         "start": "2025-10", "parent": 1},
        {"quote": _Q_SPLIT, "figure": 66169, "unit": "people", "qualifier": "approximately",
         "destinations": ["Al Fasher locality"], "parent": 3},
        {"quote": _Q_SPLIT, "figure": 11491, "unit": "people", "qualifier": "approximately",
         "destinations": ["Tawila locality"], "parent": 3},
    ]
    for f, o in zip(flows, overrides):
        f.update(o)
    return ExtractedFlowList.model_validate({"flows": flows})


def test_check_extracted_flows_accepts_al_fasher_14_despite_nbsp_in_text():
    check_extracted_flows(_AL_FASHER_14, _flows())


def test_check_extracted_flows_accepts_no_flow():
    check_extracted_flows(_AL_FASHER_14, ExtractedFlowList(flows=[]))


@pytest.mark.parametrize(("override", "reason"), [
    ({"quote": "an estimated 138,194 individuals were displaced"}, "not verbatim"),
    ({"figure": 138195}, "figure 138195 is not in quote"),
    ({"figure": 13819}, "figure 13819 is not in quote"),
    ({"figure": None}, "exactly one of figure and percentage"),
    ({"percentage": 66}, "exactly one of figure and percentage"),
    ({"start": "26-10-2025"}, "malformed date"),
    ({"end": "2026-02-30"}, "malformed date"),
    ({"start": "2026-03-02"}, "is after end"),
])
def test_check_extracted_flows_rejects_first_flow(override, reason):
    with pytest.raises(ExtractedFlowError, match=f"flow 1: .*{reason}"):
        check_extracted_flows(_AL_FASHER_14, _flows(override))


def test_check_extracted_flows_accepts_month_start_within_end_month():
    check_extracted_flows(_AL_FASHER_14, _flows({"start": "2026-03", "end": "2026-03-01"}))


@pytest.mark.parametrize(("override", "reason"), [
    ({"parent": None}, "percentage without a parent"),
    ({"percentage": 67}, "percentage 67 is not in quote"),
    ({"parent": 3}, "parent 3 is not an earlier flow"),
    ({"parent": 0}, "parent 0 is not an earlier flow"),
])
def test_check_extracted_flows_rejects_percentage_flow(override, reason):
    with pytest.raises(ExtractedFlowError, match=f"flow 3: {reason}"):
        check_extracted_flows(_AL_FASHER_14, _flows({}, {}, override))


def test_silver_table_holds_the_golden_rows_of_a_saved_answer(tmp_path):
    saved = {
        "external_id": _AL_FASHER_14.external_id, "signal_id": _AL_FASHER_14.signal_id,
        "published_at": _AL_FASHER_14.published_at, "model": "m", **_flows().model_dump(),
    }
    s3 = _FakeS3({f"extracted/iom_dtm_flash_alerts_displacement_flows/1/{_AL_FASHER_14.external_id}.json": saved})

    with (
        patch("clear_pipeline.defs.signals.lake.s3_client", return_value=s3),
        patch.object(settings, "s3_bucket", "b"),
        patch.object(settings, "iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch.object(settings, "iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
    ):
        assert dg.materialize([iom_dtm_flash_alerts_displacement_flows_silver]).success
        rows = catalog().load_table("silver.iom_dtm_flash_alerts_displacement_flows").scan().to_arrow().to_pylist()

    value_by_key = {r["flow_key"]: r["value"] for r in rows}
    got = [
        (r["value"], r["unit_type"], r["value_qualifier"], r["start_date"], r["end_date"],
         [o["location_name_raw"] for o in r["origin_locations"]],
         [d["location_name_raw"] for d in r["destination_locations"]],
         value_by_key.get(r["parent_flow_key"]))
        for r in sorted(rows, key=lambda r: -r["value"])
    ]
    # Al Fasher Update 14 in flows.json: children take the parent's origins and dates (period_source = parent_row).
    window = (date(2025, 10, 26), date(2026, 3, 1))
    origin = ["Al Fasher town and surrounding villages"]
    assert got == [
        (138194, "people", "estimate", *window, origin, [], None),
        (91208, "people", "estimate", *window, origin, ["North Darfur state"], 138194),
        (66169, "people", "approximately", *window, origin, ["Al Fasher locality"], 91208),
        (30159, "households", "estimate", *window, origin, [], None),
        (11491, "people", "approximately", *window, origin, ["Tawila locality"], 91208),
    ]
