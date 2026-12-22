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
