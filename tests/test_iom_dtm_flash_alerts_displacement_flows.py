import hashlib
import io
import json
import os
from datetime import date
from typing import cast
from unittest.mock import patch

import dagster as dg
import pytest
from botocore.exceptions import ClientError

from clear_pipeline.defs.displacement_flows import flows_locations_push, flows_push, gold
from clear_pipeline.defs.displacement_flows import silver as flows_silver
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts import (
    _extract,
    extracted_flow_store,
    silver,
)
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts._extract import FlashAlert, ExtractedFlowError, check_extracted_flows
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts.extracted_flow_store import (
    ExtractedFlow,
    ExtractedFlowList,
    SavedExtractedFlowList,
)
from clear_pipeline.defs.gx_pipeline.signal_ids import signal_id
from clear_pipeline.defs.displacement_flows.schemas import EXTRACTION_FIELDS, GOLD_SCHEMA, SCHEMA, SELECTION_FIELDS
from clear_pipeline.defs.iceberg_catalog import catalog, ensure_table, overwrite
from clear_pipeline.providers.llm import LLMProvider
from clear_pipeline.signals.config import settings


class _FakeS3:
    def __init__(self, objects: dict[str, dict | bytes]):
        self.objects = {k: v if isinstance(v, bytes) else json.dumps(v).encode() for k, v in objects.items()}

    def put_object(self, Bucket, Key, Body, ContentType):
        self.objects[Key] = Body

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def get_paginator(self, _op):
        keys = list(self.objects)

        class _P:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k} for k in keys if k.startswith(Prefix)]}

        return _P()


class _FakeLLM:
    def __init__(self, answer: ExtractedFlowList, model: str = "m", answered_by: str | None = None):
        self.answer, self.model, self.answered_by = answer, model, answered_by or model
        self.requests: list[dict] = []

    def complete_structured(self, *, system: str, user: str, schema: type, max_tokens: int) -> ExtractedFlowList:
        self.requests.append({"system": system, "user": user, "schema": schema, "max_tokens": max_tokens})
        self.model = self.answered_by
        return self.answer


def _silver(ext: str, day: str, title: str) -> dict:
    return {
        "externalId": ext, "id": f"sig-{ext}", "publishedAt": f"{day}T00:00:00Z",
        "title": title, "description": f"summary of {title}", "url": "https://x",
        "rawData": {"field_country1": "Sudan"},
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
        country_name_raw="Sudan",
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
    text=f"{_Q_TOTAL}\n{_Q_SPLIT.replace(' remain', chr(0xA0) + 'remain')}", country_name_raw="Sudan",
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
    for f, o in zip(flows, overrides, strict=False):
        f.update(o)
    return ExtractedFlowList.model_validate({"flows": flows})


def _extract_al_fasher_14(
    s3: _FakeS3, model: str, answer: ExtractedFlowList | None = None, primary: str | None = None
) -> int:
    """Materialize the extract asset over Al Fasher 14, with an LLM `model` that answers `answer`, else `_flows()`,
    and `primary` (default `model`) as the primary model; return how many times the LLM was called."""
    with (
        patch("clear_pipeline.defs.signals.lake.s3_client", return_value=s3),
        patch.object(settings, "s3_bucket", "b"),
        patch.object(_extract, "make_llm_provider") as make_llm,
        patch.dict(os.environ, {"LLM_EXTRACTION_MODEL": primary or model}),
    ):
        make_llm.return_value.complete_structured.return_value = answer or _flows()
        make_llm.return_value.model = model
        assert dg.materialize([_extract.iom_dtm_flash_alerts_displacement_flows_extracted]).success
        return make_llm.return_value.complete_structured.call_count


def _al_fasher_14_s3() -> _FakeS3:
    doc = {**_silver(_AL_FASHER_14.external_id, "2026-04-30", _AL_FASHER_14.title), "description": _AL_FASHER_14.text}
    return _FakeS3({f"silver/iom_dtm_flash_alerts/2026-04-30/{_AL_FASHER_14.external_id}.json": doc})


def test_extracted_asset_saves_the_answer_of_each_flash_alert():
    s3 = _al_fasher_14_s3()
    _extract_al_fasher_14(s3, "m")
    [(saved, _, _)] = extracted_flow_store.read_all(s3, "b", "m")
    assert (saved.external_id, saved.model, saved.country_name_raw, saved.title, saved.flows) == (
        _AL_FASHER_14.external_id, "m", "Sudan", _AL_FASHER_14.title, _flows().flows)


def test_extracted_asset_skips_a_flash_alert_with_a_valid_answer_under_the_primary_model():
    s3 = _al_fasher_14_s3()
    _extract_al_fasher_14(s3, "m")
    assert _extract_al_fasher_14(s3, "m") == 0


@pytest.mark.parametrize(("constant", "value"), [
    ("SYSTEM_PROMPT", "another prompt"), ("USER_PROMPT", "{text}\n\n{title}"), ("MAX_TOKENS", 1024),
])
def test_extracted_asset_asks_again_for_every_flash_alert_when_the_request_changes(constant, value):
    s3 = _al_fasher_14_s3()
    _extract_al_fasher_14(s3, "m")
    with patch.object(extracted_flow_store, constant, value):
        assert _extract_al_fasher_14(s3, "m") == 1


def test_ask_sends_the_system_prompt_the_flash_alert_the_schema_and_the_token_cap():
    llm = _FakeLLM(_flows())
    extracted_flow_store.ask(cast(LLMProvider, llm), title="Kadugli (Update 3)", text="1,200 people fled.")
    assert llm.requests == [{
        "system": extracted_flow_store.SYSTEM_PROMPT, "user": "Kadugli (Update 3)\n\n1,200 people fled.",
        "schema": ExtractedFlowList, "max_tokens": 8192,
    }]


def test_ask_returns_the_answer_and_the_model_that_answered_it():
    llm = _FakeLLM(_flows(), model="primary", answered_by="fallback")
    assert extracted_flow_store.ask(cast(LLMProvider, llm), title="T", text="x") == (_flows(), "fallback")


def test_extracted_asset_asks_again_for_a_quarantined_flash_alert():
    s3 = _al_fasher_14_s3()
    _extract_al_fasher_14(s3, "m", answer=_flows({"figure": 138195}))
    assert _extract_al_fasher_14(s3, "m") == 1


def test_extracted_asset_asks_again_for_a_flash_alert_answered_only_by_a_fallback_model():
    s3 = _al_fasher_14_s3()
    _extract_al_fasher_14(s3, "fallback", primary="primary")
    assert _extract_al_fasher_14(s3, "primary") == 1


def test_extracted_asset_keeps_the_answers_of_each_model():
    s3 = _al_fasher_14_s3()
    _extract_al_fasher_14(s3, "model-a")
    _extract_al_fasher_14(s3, "model-b")
    assert sorted(s.model for s, _, _ in extracted_flow_store.read_all(s3, "b", "model-a")) == ["model-a", "model-b"]


def test_extracted_asset_quarantines_a_rejected_answer_and_keeps_running():
    s3 = _al_fasher_14_s3()
    _extract_al_fasher_14(s3, "m", answer=_flows({"figure": 138195}))
    assert extracted_flow_store.read_all(s3, "b", "m") == []
    [key] = [k for k in s3.objects if k.startswith("quarantine/iom_dtm_flash_alerts_displacement_flows/")]
    assert key.endswith(f"/{_AL_FASHER_14.external_id}.json")
    quarantined = json.loads(s3.objects[key])
    assert quarantined["flows"][0]["figure"] == 138195
    assert "figure 138195 is not in quote" in quarantined["reason"]


def test_extracted_asset_opens_one_glitchtip_issue_per_run_listing_its_quarantined_answers():
    s3 = _al_fasher_14_s3()
    other = {**_silver("iom_dtm_flash_alert:2", "2026-04-30", _AL_FASHER_14.title), "description": _AL_FASHER_14.text}
    s3.objects["silver/iom_dtm_flash_alerts/2026-04-30/iom_dtm_flash_alert:2.json"] = json.dumps(other).encode()
    with patch.object(_extract, "capture_message") as capture:
        _extract_al_fasher_14(s3, "m", answer=_flows({"figure": 138195}))
        _extract_al_fasher_14(s3, "m", answer=_flows({"figure": 138195}))
    first, second = capture.call_args_list
    for external_id in (_AL_FASHER_14.external_id, "iom_dtm_flash_alert:2"):
        assert f"{external_id}: flow 1: figure 138195 is not in quote" in first.args[0]
    assert first.kwargs["level"] == "error"
    assert first.kwargs["fingerprint"] != second.kwargs["fingerprint"]


def test_extracted_answer_uses_latest_extractor_only_under_the_primary_model():
    s3 = _al_fasher_14_s3()
    _extract_al_fasher_14(s3, "fallback")
    _extract_al_fasher_14(s3, "primary")
    got = sorted((s.model, latest) for s, _, latest in extracted_flow_store.read_all(s3, "b", "primary"))
    assert got == [("fallback", False), ("primary", True)]


def test_extracted_asset_names_its_folder_after_the_hash_of_the_manifest():
    s3 = _al_fasher_14_s3()
    _extract_al_fasher_14(s3, "m")
    [key] = [k for k in s3.objects if k.endswith("/_logic_version.json")]
    manifest = json.loads(s3.objects[key])
    assert manifest.pop("created_at")
    assert manifest["model"] == "m"
    assert key.split("/")[-2] == hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()[:12]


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


def test_keep_counted_flows_keeps_only_the_figure_of_a_flow_with_both():
    flow = _extract.keep_counted_flows(_flows({}, {}, {}, {"percentage": 66})).flows[3]
    assert (flow.figure, flow.percentage) == (66169, None)


def test_keep_counted_flows_drops_a_flow_with_neither_and_renumbers_later_parents():
    flows = _extract.keep_counted_flows(_flows({}, {"figure": None})).flows
    assert [(f.figure, f.percentage, f.parent) for f in flows] == [
        (138194, None, None), (None, 66, 1), (66169, None, 2), (11491, None, 2)]


def _silver_rows(tmp_path, external_id: str, extracted: ExtractedFlowList, primary: str = "m") -> list[dict]:
    """Materialize the silver asset over one answer saved by model "m" and return the table's rows."""
    return _silver_run(tmp_path, external_id, extracted, primary)[1]


def _silver_run(
    tmp_path, external_id: str, extracted: ExtractedFlowList, primary: str = "m",
) -> tuple[dg.ExecuteInProcessResult, list[dict]]:
    s3 = _FakeS3({})
    extracted_flow_store.save(s3, "b", SavedExtractedFlowList(
        external_id=external_id, signal_id=signal_id(external_id), published_at="2026-04-30T00:00:00Z", model="m",
        country_name_raw="Sudan", title=_AL_FASHER_14.title, flows=extracted.flows,
    ))
    with (
        patch("clear_pipeline.defs.signals.lake.s3_client", return_value=s3),
        patch.object(settings, "s3_bucket", "b"),
        patch.object(settings, "iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch.object(settings, "iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
        patch.dict(os.environ, {"LLM_EXTRACTION_MODEL": primary}),
    ):
        os.environ.pop("LLM_EXTRACTION_API_KEY", None)
        result = dg.materialize([silver.iom_dtm_flash_alerts_displacement_flows_silver])
        assert result.success
        return result, catalog().load_table("silver.iom_dtm_flash_alerts_displacement_flows").scan().to_arrow().to_pylist()


def test_displacement_flows_silver_holds_the_rows_of_every_source_table(tmp_path):
    _, iom_rows = _silver_run(tmp_path, _AL_FASHER_14.external_id, _flows())
    with (
        patch.object(settings, "iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch.object(settings, "iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
    ):
        idmc_rows = [{**iom_rows[0], "flow_id": "idmc:900001", "source_provider": "idmc"}]
        overwrite(ensure_table("silver", "idmc_displacement_flows", SCHEMA), idmc_rows)
        assert dg.materialize([flows_silver.displacement_flows_silver]).success
        rows = catalog().load_table("silver.displacement_flows").scan().to_arrow().to_pylist()
    assert sorted(rows, key=str) == sorted(iom_rows + idmc_rows, key=str)


def test_silver_marks_the_newest_flash_alert_of_each_series_latest():
    def row(flow_id, series, day, uses_latest_extractor=True):
        return {"flow_id": flow_id, "signal_series": series, "recording_date": date(2026, *day),
                "uses_latest_extractor": uses_latest_extractor}

    rows = silver.mark_latest([
        row("nd-older", "North Darfur", (3, 1)),
        row("nd-newest-1", "North Darfur", (4, 30)),
        row("nd-newest-2", "North Darfur", (4, 30)),
        row("nd-old-version", "North Darfur", (5, 1), uses_latest_extractor=False),
        row("kordofan", "Kordofan Region", (6, 30)),
        row("overview", None, (7, 1)),
    ])

    assert sorted(r["flow_id"] for r in rows if r["is_latest"]) == ["kordofan", "nd-newest-1", "nd-newest-2"]


def test_gold_keeps_the_latest_rows_of_every_source(tmp_path):
    def row(flow_id, source, series, is_latest):
        return {"flow_id": flow_id, "source_provider": source, "signal_series": series, "is_latest": is_latest}
    with (
        patch.object(settings, "iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch.object(settings, "iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
    ):
        overwrite(ensure_table("silver", "displacement_flows", SCHEMA), [
            row("nd", "iom_dtm_flash_alerts", "North Darfur", True),
            row("nd-older", "iom_dtm_flash_alerts", "North Darfur", False),
            row("recommended", "idmc", "41598", True),
            row("triangulation", "idmc", "41598", False),
            row("unset", "idmc", "41598", None),
        ])
        result = dg.materialize([gold.displacement_flows_gold])
        rows = catalog().load_table("gold.displacement_flows").scan().to_arrow().to_pylist()
    assert sorted(r["flow_id"] for r in rows) == ["nd", "recommended"]
    assert not SELECTION_FIELDS & rows[0].keys()
    assert result.asset_materializations_for_node("displacement_flows_gold")[0].metadata["series"].value == 2


def test_push_splits_gold_into_flows_and_their_places(tmp_path):
    def row(flow_id, origins, destinations):
        return {"flow_id": flow_id,
                "origin_locations": [{"location_name_raw": n} for n in origins],
                "destination_locations": [{"location_name_raw": n} for n in destinations]}
    with (
        patch.object(settings, "iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch.object(settings, "iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
    ):
        overwrite(ensure_table("gold", "displacement_flows", GOLD_SCHEMA), [
            row("a", ["El Fasher", "El Fasher", None], ["Tawila", "El Fasher"]),
            row("b", [], []),
        ])
        dg.materialize([
            flows_locations_push.displacement_flow_locations_push,
            flows_push.displacement_flows_push,
        ])
        flows_table = catalog().load_table("push.displacement_flows")
        flows = flows_table.scan().to_arrow().to_pylist()
        places = catalog().load_table("push.displacement_flow_locations").scan().to_arrow().to_pylist()
    assert sorted(r["flow_id"] for r in flows) == ["a", "b"]
    assert not {"origin_locations", "destination_locations", *SELECTION_FIELDS, *EXTRACTION_FIELDS} & set(
        flows_table.schema().column_names)
    assert sorted((r["flow_id"], r["role"], r["location_name_raw"]) for r in places) == [
        ("a", "destination", "El Fasher"), ("a", "destination", "Tawila"), ("a", "origin", "El Fasher"),
    ]


def test_silver_reports_the_parts_it_drops_by_signal_id(tmp_path):
    extracted = ExtractedFlowList(flows=[
        ExtractedFlow(quote="343,473 displaced from Aj Jazirah state", figure=343473, unit="people",
                      origins=["Aj Jazirah state"]),
        ExtractedFlow(quote="an estimated 15,129 IDPs were already displaced", figure=15129, unit="people", parent=1),
    ])

    result, _ = _silver_run(tmp_path, "iom_dtm_flash_alert:45376", extracted)

    [materialization] = result.asset_materializations_for_node("iom_dtm_flash_alerts_displacement_flows_silver")
    assert materialization.metadata["parts_dropped"].value == {"dd94782d-a69e-5ab1-97ac-1d96a5064035": 1}


def test_silver_rows_use_latest_extractor_only_under_the_primary_model(tmp_path):
    assert {r["uses_latest_extractor"] for r in _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows())} == {True}
    assert {r["uses_latest_extractor"] for r in _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows(), "other")} == {False}


def test_silver_table_holds_the_golden_rows_of_a_saved_answer(tmp_path):
    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows())

    value_by_key = {r["flow_id"]: r["value"] for r in rows}
    got = [
        (r["value"], r["value_people"], r["unit_type"], r["value_qualifier"],
         r["start_date"], r["start_date_accuracy"], r["end_date"], r["end_date_accuracy"],
         [o["location_name_raw"] for o in r["origin_locations"]],
         [d["location_name_raw"] for d in r["destination_locations"]],
         value_by_key.get(r["parent_flow_id"]))
        for r in sorted(rows, key=lambda r: -r["value"])
    ]
    # Al Fasher Update 14 in flows.json: children take the parent's origins and dates (period_source = parent_row).
    window = (date(2025, 10, 26), "Day", date(2026, 3, 1), "Day")
    origin = ["Al Fasher town and surrounding villages"]
    assert got == [
        (138194, 138194, "people", "estimate", *window, origin, [], None),
        (91208, 91208, "people", "estimate", *window, origin, ["North Darfur state"], 138194),
        (66169, 66169, "people", "approximately", *window, origin, ["Al Fasher locality"], 91208),
        (30159, None, "households", "estimate", *window, origin, [], None),
        (11491, 11491, "people", "approximately", *window, origin, ["Tawila locality"], 91208),
    ]


def test_silver_rows_carry_their_signal_quote_source_recording_date_and_logic_version(tmp_path):
    extracted = _flows()

    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, extracted)

    got = sorted(
        (r["signal_id"], r["relevant_text"], r["source_provider"], r["recording_date"], r["extractor_version"])
        for r in rows
    )
    assert got == sorted(
        (signal_id(_AL_FASHER_14.external_id), f.quote, "iom_dtm_flash_alerts", date(2026, 4, 30),
         extracted_flow_store._logic_version("m"))
        for f in extracted.flows
    )


@pytest.mark.parametrize(("gender", "age_group", "aggregation_level"), [
    (None, None, "total"),
    ("Both", None, "total"),
    ("F", None, "disaggregated"),
    (None, "<5", "disaggregated"),
    ("Both", "60+", "disaggregated"),
])
def test_silver_row_is_disaggregated_only_when_it_counts_a_demographic_subset(
    tmp_path, gender, age_group, aggregation_level,
):
    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows({"gender": gender, "age_group": age_group}))

    [row] = [r for r in rows if r["value"] == 138194]
    assert (row["gender"], row["age_group"], row["aggregation_level"]) == (gender, age_group, aggregation_level)


@pytest.mark.parametrize("split", [{"gender": "F"}, {"age_group": "<5"}])
def test_silver_rows_split_by_gender_or_age_have_their_own_flow_id(tmp_path, split):
    same_place = {"destinations": ["Al Fasher locality"]}
    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows({}, {}, {}, same_place, {**same_place, **split}))

    assert len({r["flow_id"] for r in rows}) == len(rows)


def _row(quote: str, origins: list[str], parent: dict | None = None) -> dict:
    places = [{"location_name_raw": n} for n in origins]
    return {"relevant_text": quote, "origin_locations": places, "destination_locations": [], "unit_type": "people",
            "gender": None, "age_group": None, "parent": parent}


def test_assign_flow_ids_links_each_row_to_its_direct_parent():
    total = _row("5,000 fled Al Fasher", ["Al Fasher"])
    tawila = {**_row("of whom 60% to Tawila", [], total), "destination_locations": [{"location_name_raw": "Tawila"}]}
    children = {**_row("of those, 25% under 5", [], tawila), "age_group": "<5"}
    rows = [total, tawila, children]

    silver.assign_flow_ids("a:1", rows)

    assert [r["parent_flow_id"] for r in rows] == [None, total["flow_id"], tawila["flow_id"]]
    assert all("parent" not in r for r in rows)


def test_assign_flow_ids_keeps_place_names_as_written():
    rows = [_row("5,000 fled Al Fasher", ["Al Fasher"]), _row("5,000 fled al  fasher", ["al  fasher"])]

    silver.assign_flow_ids("a:1", rows)

    assert rows[0]["flow_id"] != rows[1]["flow_id"]


def test_assign_flow_ids_raises_with_both_quotes_when_two_rows_share_an_id():
    rows = [_row("5,000 fled A and B", ["A", "B"]), _row("up from 3,000 who fled B and A", ["B", "A"])]

    with pytest.raises(ValueError, match="a:1: 2 rows share flow_id") as e:
        silver.assign_flow_ids("a:1", rows)
    assert '"5,000 fled A and B"' in str(e.value) and '"up from 3,000 who fled B and A"' in str(e.value)


def test_assign_flow_ids_drops_a_child_that_shares_its_parent_id():
    total = _row("343,473 displaced from Aj Jazirah state", ["Aj Jazirah"])
    already = _row("among them 15,129 were already displaced (secondary displacement)", ["Aj Jazirah"], total)

    kept = silver.assign_flow_ids("iom_dtm_flash_alert:45376", [total, already])

    assert [r["relevant_text"] for r in kept] == ["343,473 displaced from Aj Jazirah state"]


def test_silver_rows_carry_the_flash_alert_country_and_their_places_only_names(tmp_path):
    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows())

    places = [p for r in rows for p in r["origin_locations"] + r["destination_locations"]]
    assert {r["country_raw"] for r in rows} == {"Sudan"}
    assert places and all(p["location_name_raw"] for p in places)
    assert {(p["country_iso3"], p["location_accuracy"], p["lat"], p["lon"]) for p in places} == {(None, None, None, None)}


def test_silver_rows_carry_the_signal_series_of_their_flash_alert_title(tmp_path):
    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows())

    assert {r["signal_series"] for r in rows} == {"North Darfur"}


# Every Sudan flash alert title in IOM's export as of 2026-11-29, by the series it belongs to.
_TITLES_BY_SERIES = {
    "South Darfur": ["Sudan — Emergency Event Tracking Flash Report Tulus and Gereida, South Darfur 2"],
    "Aj Jazirah": [
        "DTM Sudan Focused Flash Alert Aj Jazirah (001)",
        *(f"DTM Sudan Focused Flash Alert: Aj Jazirah (Update 00{n})" for n in (2, 3, 4)),
    ],
    "North Darfur": [
        *(f"DTM Sudan Focused Flash Alert North Darfur (Update 00{n})" for n in (1, 2, 3)),
        "DTM Sudan - Focused Flash Alert North Darfur (Update 004)",
        "DTM Sudan Focused Flash Alert: Al Fasher North Darfur (Update 005)",
        "DTM Sudan Focused Flash Alert: North Darfur (Update 006)",
        "DTM Sudan Focused Flash Alert: Al Fasher (Zamzam IDP Camp), North Darfur (Update 007)",
        "DTM Sudan Focused Flash Alert: Al Fasher (Zamzam IDP Camp), North Darfur (Update 008)",
        *(f"DTM Sudan Focused Flash Alert: Al Fasher, North Darfur (Update {n})" for n in ("009", "010", "011", "012")),
        "DTM Sudan Focused Flash Alert: Al Fasher, North Darfur (13)",
        "DTM Focused Flash Alert: Al Fasher, North Darfur (Update 14)",
    ],
    "Sennar": ["DTM Sudan Focused Flash Alert Sennar (Update 001)"],
    "West Kordofan": [f"DTM Sudan Focused Flash Alert: West Kordofan (Update 00{n})" for n in (1, 2)],
    "North Kordofan": ["Sudan — Focused Flash Alert: North Kordofan (Update 1) "],
    "Kordofan Region": [
        *(f"DTM Sudan Focused Flash Alert: Kordofan Region ({n})" for n in (1, 2, 3, 4, 6)),
        "DTM Sudan Focused Flash Alert: Kordofan Region (5) ",
    ],
    "Blue Nile State": [
        "DTM Focused Flash Alert: Blue Nile State (1) ",
        *(f"DTM Focused Flash Alert: Blue Nile State (Update 00{n})" for n in (2, 3)),
    ],
    # Overviews cover all of Sudan and repeat the states' figures, so they belong to no series.
    None: [
        "DTM Sudan — Flash Alert Overview (April-May 2024)",
        "DTM Sudan — Flash Alert Overview (June-July 2024)",
        "DTM Sudan - Flash Alert Overview (August - September 2024)",
        "DTM Sudan - Flash Alert Overview (October - November 2024)",
        "DTM Sudan - Flash Alert Overview (December 2024 - January 2025)",
    ],
}


@pytest.mark.parametrize(
    ("title", "series"), [(t, s) for s, titles in _TITLES_BY_SERIES.items() for t in titles],
)
def test_signal_series_of_each_sudan_flash_alert_title(title, series):
    assert silver.signal_series(title) == series


def test_silver_rows_are_idp_displacement_flows_with_their_undecided_columns_null(tmp_path):
    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows())

    got = {
        (r["measure_kind"], r["movement_type"], r["population_type"], r["report_id"], r["household_size"]) for r in rows
    }
    assert got == {("flow", "displacement", "IDP", None, None)}


_Q_ZAMZAM = [
    "North Darfur remained an epicenter of clashes since the onset of the conflict on 15 April 2023: an estimated"
    " 781,998 individuals (155,602 households) were displaced from Al Fasher town and Zamzam IDP Camp.",
    "In April and May 2025, DTM recorded an estimated 498,955 IDPs displaced from Zamzam IDP Camp in Sudan.",
    "As of 29 June 2025, an estimated 436,685 IDPs displaced from Zamzam Camp were recorded across 26 localities"
    " in four states across Sudan.",
    "IDPs from Zamzam were primarily displaced to locations across Tawila (75%) and Al Fasher (10%) localities.",
]


def test_silver_child_dates_follow_what_it_states(tmp_path):
    extracted = ExtractedFlowList.model_validate({"flows": [
        {"quote": _Q_ZAMZAM[0], "figure": 781998, "unit": "people", "qualifier": "estimate",
         "origins": ["Al Fasher town and Zamzam IDP Camp"], "start": "2023-04-15", "end": "2025-06-29"},
        {"quote": _Q_ZAMZAM[1], "figure": 498955, "unit": "people", "qualifier": "estimate",
         "origins": ["Zamzam IDP Camp"], "start": "2025-04", "end": "2025-05", "parent": 1},
        {"quote": _Q_ZAMZAM[2], "figure": 436685, "unit": "people", "qualifier": "estimate",
         "origins": ["Zamzam Camp"], "end": "2025-06-29", "parent": 2},
        {"quote": _Q_ZAMZAM[3], "percentage": 75, "unit": "people", "destinations": ["Tawila locality"], "parent": 3},
    ]})

    rows = _silver_rows(tmp_path, "iom_dtm_flash_alert:zamzam-april-june-2025", extracted)

    # Signal cmvz0rnyj000lrsyrof5bi0g4 in flows.csv, rows -01 to -04.
    got = [(r["value"], r["start_date"], r["start_date_accuracy"], r["end_date"], r["end_date_accuracy"])
           for r in sorted(rows, key=lambda r: -r["value"])]
    assert got == [
        (781998, date(2023, 4, 15), "Day", date(2025, 6, 29), "Day"),
        (498955, date(2025, 4, 1), "Month", date(2025, 5, 31), "Month"),
        (436685, date(2025, 4, 1), "Month", date(2025, 6, 29), "Day"),
        (327514, date(2025, 4, 1), "Month", date(2025, 6, 29), "Day"),
    ]


def test_silver_child_keeps_its_day_when_the_parent_month_starts_on_it(tmp_path):
    extracted = ExtractedFlowList.model_validate({"flows": [
        {"quote": _Q_ZAMZAM[1], "figure": 498955, "unit": "people", "qualifier": "estimate",
         "origins": ["Zamzam IDP Camp"], "start": "2025-04", "end": "2025-05"},
        {"quote": _Q_ZAMZAM[2], "figure": 436685, "unit": "people", "qualifier": "estimate",
         "origins": ["Zamzam Camp"], "start": "2025-04-01", "end": "2025", "parent": 1},
    ]})

    rows = _silver_rows(tmp_path, "iom_dtm_flash_alert:zamzam-day-on-month-boundary", extracted)

    child = next(r for r in rows if r["value"] == 436685)
    assert (child["start_date"], child["start_date_accuracy"]) == (date(2025, 4, 1), "Day")
    assert (child["end_date"], child["end_date_accuracy"]) == (date(2025, 5, 31), "Month")


def test_silver_percentage_child_rounds_halves_up(tmp_path):
    extracted = ExtractedFlowList.model_validate({"flows": [
        {"quote": _Q_ZAMZAM[2], "figure": 436685, "unit": "people", "qualifier": "estimate",
         "origins": ["Zamzam Camp"], "end": "2025-06-29"},
        {"quote": _Q_ZAMZAM[3], "percentage": 10, "unit": "people", "destinations": ["Al Fasher locality"], "parent": 1},
    ]})

    rows = _silver_rows(tmp_path, "iom_dtm_flash_alert:zamzam-april-june-2025", extracted)

    # flows.csv row cmvz0rnyj000lrsyrof5bi0g4-05: 10% of 436,685 = 43,668.5 → 43,669.
    assert sorted(r["value"] for r in rows) == [43669, 436685]


def test_silver_percentage_of_a_percentage_child_counts_from_its_parents_value(tmp_path):
    quote = "Of 2,000 IDPs displaced from Zamzam Camp, 60% arrived in Tawila; of those, 25% were children under 5."
    extracted = ExtractedFlowList.model_validate({"flows": [
        {"quote": quote, "figure": 2000, "unit": "people", "origins": ["Zamzam Camp"]},
        {"quote": quote, "percentage": 60, "unit": "people", "destinations": ["Tawila locality"], "parent": 1},
        {"quote": quote, "percentage": 25, "unit": "people", "destinations": ["Tawila locality"], "age_group": "<5",
         "parent": 2},
    ]})

    rows = _silver_rows(tmp_path, "iom_dtm_flash_alert:nested-percentages", extracted)

    value_by_key = {r["flow_id"]: r["value"] for r in rows}
    got = sorted((r["value"], value_by_key.get(r["parent_flow_id"])) for r in rows)
    assert got == [(300, 1200), (1200, 2000), (2000, None)]


def test_silver_percentage_row_carries_its_derivation_and_figure_rows_none(tmp_path):
    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows())

    got = sorted(((r["value"], r["derivation"]) for r in rows), key=lambda vd: -vd[0])
    # flows.csv derivation of Al Fasher Update 14's 66%, with "half_up" naming the rounding silver applies.
    derivation = {"percentage": 66.0, "base_figure": 138194, "base_unit": "people", "base_quote": _Q_TOTAL,
                  "rounding": "half_up"}
    assert got == [(138194, None), (91208, derivation), (66169, None), (30159, None), (11491, None)]


def test_silver_percentage_of_a_parent_in_other_units_and_its_percentage_children_have_no_value(tmp_path):
    # 66% of people taken from the households row, then a percentage of that row.
    extracted = _flows({}, {}, {"parent": 2}, {"figure": None, "percentage": 66, "qualifier": None})

    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, extracted)

    got = sorted((r["value"] or 0, r["value_people"], r["derivation"]) for r in rows)
    assert got == [(0, None, None), (0, None, None), (11491, 11491, None), (30159, None, None),
                   (138194, 138194, None)]


def _stamps(rows: list[dict]) -> dict:
    return {r["flow_id"]: (r["created_at"], r["updated_at"]) for r in rows}


def test_silver_rows_first_written_are_created_and_updated_at_once(tmp_path):
    rows = _silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows())

    assert all(r["created_at"] is not None and r["created_at"] == r["updated_at"] for r in rows)


def test_silver_rerun_keeps_the_stamps_of_unchanged_rows(tmp_path):
    first = _stamps(_silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows()))

    assert _stamps(_silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows())) == first


def test_silver_rerun_moves_only_updated_at_of_a_changed_row(tmp_path):
    first = _stamps(_silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows()))
    second = _stamps(_silver_rows(tmp_path, _AL_FASHER_14.external_id, _flows({}, {"figure": 30000})))

    changed = [i for i in first if second[i] != first[i]]
    assert len(changed) == 1
    (created, updated), (old_created, old_updated) = second[changed[0]], first[changed[0]]
    assert created == old_created and updated > old_updated
