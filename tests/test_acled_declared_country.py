from __future__ import annotations

from unittest.mock import patch

import pytest

from clear_pipeline.providers import acled, clear_api, location

SUDAN_L0 = "3c7edcfb-85f1-46e4-8a7b-29651f73d740"
L0_ROWS = [
    {"id": SUDAN_L0, "name": "Sudan", "level": 0},
    {"id": "fd3e8bb7-70db-44e8-b1a8-2de13983d594", "name": "Venezuela (Bolivarian Republic of)", "level": 0},
]

ADIKONG = {
    "acled_id": "SDN12345",
    "title": "Explosions/Remote violence in Adikong (Military Forces of Sudan vs Rapid Support Forces)",
    "description": "An air strike was reported.",
    "severity": 4,
    "fatalities": 2,
    "lat": 13.4611,
    "lng": 22.2303,
    "country": "Sudan",
    "admin1": "West Darfur",
    "admin2": "El Geneina",
    "location": "Adikong",
    "event_date": "2026-12-17",
    "source_url": "https://example.org/report",
    "raw": {"country": "Sudan"},
}


@pytest.fixture(autouse=True)
def _l0_locations():
    location.invalidate_locations_cache()
    with patch.object(location, "get_locations_by_level", return_value=L0_ROWS):
        yield
    location.invalidate_locations_cache()


def _build(event: dict) -> dict:
    with (
        patch.object(acled, "enrich_with_geoparser", lambda *a, **k: None),
        patch.object(acled, "extract_event", lambda **k: None),
    ):
        return acled.build_acled_signal_input(event, "source-1")


def test_an_acled_event_declares_the_country_it_reports():
    built = _build(ADIKONG)
    assert built["lat"] == 13.4611
    assert built["lng"] == 22.2303
    assert built["countryLocationId"] == SUDAN_L0


def test_an_event_with_no_coordinates_declares_no_country():
    built = _build({**ADIKONG, "lat": None, "lng": None})
    assert "countryLocationId" not in built
    assert "lat" not in built


def test_an_unknown_country_name_is_left_out_rather_than_guessed():
    built = _build({**ADIKONG, "country": "Atlantis"})
    assert "countryLocationId" not in built


def test_a_missing_country_name_is_left_out():
    built = _build({**ADIKONG, "country": ""})
    assert "countryLocationId" not in built


def test_clear_api_without_the_field_still_gets_the_signal_created():
    calls: list[dict] = []

    def execute(query, variables, *args):
        calls.append(variables["input"])
        if "countryLocationId" in variables["input"]:
            raise clear_api.GraphQLErrors(
                [{"message": 'Field "countryLocationId" is not defined by type CreateSignalInput.'}]
            )
        return {"createSignal": {"id": "sig-1"}}

    with (
        patch.object(clear_api, "_execute_with_run", execute),
        patch.object(clear_api, "_run_fields", lambda: {}),
        patch.object(clear_api, "_country_location_supported", True),
    ):
        created = clear_api.create_signal({"title": "t", "countryLocationId": SUDAN_L0})
        again = clear_api.create_signal({"title": "t2", "countryLocationId": SUDAN_L0})

    assert created == {"id": "sig-1"}
    assert again == {"id": "sig-1"}
    assert "countryLocationId" in calls[0]
    assert "countryLocationId" not in calls[1]
    assert "countryLocationId" not in calls[2]


def test_an_unrelated_create_failure_is_not_swallowed():
    def execute(query, variables, *args):
        raise clear_api.GraphQLErrors([{"message": "Signal source not found."}])

    with (
        patch.object(clear_api, "_execute_with_run", execute),
        patch.object(clear_api, "_run_fields", lambda: {}),
        patch.object(clear_api, "_country_location_supported", True),
    ):
        with pytest.raises(clear_api.GraphQLErrors):
            clear_api.create_signal({"title": "t", "countryLocationId": SUDAN_L0})


def test_a_country_refusal_does_not_disable_the_run_inputs():
    refusal = [{
        "message": 'Field "countryLocationId" is not defined by type "CreateSignalInput". Did you mean "locationId"?',
        "locations": [{"line": 2, "column": 3}],
        "extensions": {"code": "GRAPHQL_VALIDATION_FAILED"},
    }]
    sent: list[dict] = []

    def execute(query, variables):
        sent.append(variables["input"])
        if "countryLocationId" in variables["input"]:
            raise clear_api.GraphQLErrors(refusal)
        return {"createSignal": {"id": "sig-1"}}

    with (
        patch.object(clear_api, "_execute", execute),
        patch.object(clear_api, "_run_fields", lambda: {"runId": "run-1", "pipelineVersion": "abc123"}),
        patch.object(clear_api, "_country_location_supported", True),
        patch.object(clear_api, "_run_inputs_supported", True),
    ):
        created = clear_api.create_signal({"title": "t", "countryLocationId": SUDAN_L0})
        still_supported = clear_api._run_inputs_supported

    assert created == {"id": "sig-1"}
    assert still_supported is True
    assert not clear_api._rejects_run_inputs(clear_api.GraphQLErrors(refusal))
    assert any("countryLocationId" not in i and i.get("runId") == "run-1" for i in sent)


def test_a_clear_api_that_knows_neither_field_still_creates_the_signal():
    refusal = [
        {"message": 'Field "countryLocationId" is not defined by type "CreateSignalInput".'},
        {"message": 'Field "runId" is not defined by type "CreateSignalInput".'},
    ]
    sent: list[dict] = []

    def execute(query, variables):
        sent.append(variables["input"])
        bad = [k for k in ("countryLocationId", "runId", "pipelineVersion") if k in variables["input"]]
        if bad:
            raise clear_api.GraphQLErrors(refusal)
        return {"createSignal": {"id": "sig-1"}}

    with (
        patch.object(clear_api, "_execute", execute),
        patch.object(clear_api, "_run_fields", lambda: {"runId": "run-1", "pipelineVersion": "abc123"}),
        patch.object(clear_api, "_country_location_supported", True),
        patch.object(clear_api, "_run_inputs_supported", True),
    ):
        created = clear_api.create_signal({"title": "t", "countryLocationId": SUDAN_L0})

    assert created == {"id": "sig-1"}
    assert sent[-1] == {"title": "t"}


def test_a_transient_country_lookup_failure_keeps_the_coordinates():
    import httpx as _httpx

    def boom(level):
        raise _httpx.ConnectError("clear-api unreachable")

    with patch.object(location, "get_locations_by_level", boom):
        location.invalidate_locations_cache()
        built = _build(ADIKONG)

    assert built["lat"] == 13.4611
    assert built["lng"] == 22.2303
    assert "countryLocationId" not in built


def test_a_graphql_country_lookup_failure_keeps_the_coordinates():
    def boom(level):
        raise clear_api.GraphQLErrors([{"message": "transient server state"}])

    with patch.object(location, "get_locations_by_level", boom):
        location.invalidate_locations_cache()
        built = _build(ADIKONG)

    assert "countryLocationId" not in built
    assert built["lat"] == 13.4611


def test_a_configuration_failure_is_not_swallowed():
    def boom(level):
        raise clear_api.ClearApiError("clear-api 401 (non-retryable): bad api key")

    with patch.object(location, "get_locations_by_level", boom):
        location.invalidate_locations_cache()
        with pytest.raises(clear_api.ClearApiError):
            _build(ADIKONG)
