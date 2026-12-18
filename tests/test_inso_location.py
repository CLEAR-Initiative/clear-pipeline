from pathlib import Path
from unittest.mock import patch

import pytest

from clear_pipeline.defs.signals import connectors, stages
from clear_pipeline.defs.signals.connectors import InsoConnector, LocatingSource
from clear_pipeline.providers import inso, location
from clear_pipeline.providers.llm import LLMUnavailableError
from clear_pipeline.providers.location import LocationsUnavailableError, PlacedBy, Placement

GOLDEN = Path(__file__).parent / "golden" / "inso"
REPORT = inso.parse((GOLDEN / "01_multi_incident.eml").read_bytes())
L0 = [
    {"id": "loc-ss", "name": "South Sudan", "level": 0, "pCode": "SS"},
    {"id": "loc-sd", "name": "Sudan", "level": 0, "pCode": "SD"},
]
ROW = {
    "id": "sig-inso-1",
    "externalId": "inso:SDN/Darfur/IR/20262010/R1:2",
    "title": "Armed men loot shops in Tawila",
    "description": "On 19 October, armed men looted shops in Tawila, North Darfur.",
    "publishedAt": "2026-10-20T09:30:00+00:00",
    "originLocation": None,
    "generalLocation": None,
    "destinationLocation": None,
    "countries": [{"id": "loc-sd", "name": "Sudan", "pCode": "SD"}],
}


def _view(**row):
    return InsoConnector().project(REPORT, {**ROW, **row})


def _locate(view):
    with patch.object(connectors, "locate_from_text",
                      return_value=Placement("sd-nd-tawila", PlacedBy.AREA_CHOSEN)) as locate:
        return InsoConnector().locate(view).location_id, locate


def test_inso_is_a_locating_source():
    assert isinstance(InsoConnector(), LocatingSource)


def test_view_carries_the_country_of_the_signal():
    assert _view().location_name == "Sudan"


def test_a_signal_without_a_country_is_left_unlocated():
    assert _locate(_view(countries=[]))[0] is None


def test_locate_reads_the_incident_text_inside_the_signal_country():
    result, locate = _locate(_view())
    assert result == "sd-nd-tawila"
    locate.assert_called_once_with(ROW["title"], ROW["description"], "Sudan", country_code="sd", plan=False)


def test_a_long_form_header_country_is_not_mistaken_for_its_neighbour():
    assert location.match_country("Republic of Sudan", L0).location_id == "loc-sd"
    assert location.match_country("Republic of South Sudan", L0).location_id == "loc-ss"


CONGOS = [
    {"id": "loc-cg", "name": "Republic of the Congo", "level": 0, "pCode": "CG"},
    {"id": "loc-cd", "name": "Democratic Republic of the Congo", "level": 0, "pCode": "CD"},
]


def test_an_exact_country_name_wins_over_a_long_form_collision():
    for l0 in (CONGOS, CONGOS[::-1]):
        assert location.match_country("Democratic Republic of the Congo", l0).location_id == "loc-cd"
        assert location.match_country("Republic of the Congo", l0).location_id == "loc-cg"


def test_a_long_form_matching_several_countries_is_unknown():
    assert location.match_country("Congo", CONGOS) is None


def test_a_long_form_still_matches_a_single_country():
    l0 = [{"id": "loc-ve", "name": "Venezuela", "level": 0, "pCode": "VE"}]
    assert location.match_country("Bolivarian Republic of Venezuela", l0).location_id == "loc-ve"


def test_a_country_without_a_pcode_is_located_without_geocoding():
    _, locate = _locate(_view(countries=[{"id": "loc-sd", "name": "Sudan", "pCode": None}]))
    assert locate.call_args.kwargs["country_code"] is None


@pytest.mark.parametrize("error", [LocationsUnavailableError("down"), LLMUnavailableError("billing")])
def test_locate_lets_an_outage_through(error):
    with (
        patch.object(connectors, "locate_from_text", side_effect=error),
        pytest.raises(type(error)),
    ):
        InsoConnector().locate(_view())


def test_drain_locates_an_unplaced_incident_before_grouping():
    connector = InsoConnector()
    located = {"id": "sd-nd-tawila", "name": "Tawila", "level": 2, "ancestorIds": ["sd", "sd-nd"]}
    with (
        patch.object(connector, "locate", return_value=Placement("sd-nd-tawila", PlacedBy.AREA_CHOSEN)),
        patch.object(stages, "update_signal_location", return_value={"id": ROW["id"], "generalLocation": located}) as update,
    ):
        row = stages._locate_if_unplaced(connector, _view(), dict(ROW))
    update.assert_called_once_with("sig-inso-1", "sd-nd-tawila")
    assert row["generalLocation"] == located
