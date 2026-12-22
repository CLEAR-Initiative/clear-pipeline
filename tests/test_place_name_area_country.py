from __future__ import annotations

from contextlib import contextmanager
from unittest.mock import patch

from clear_pipeline.defs.signals import placement
from clear_pipeline.defs.signals.placement import SourceArea
from clear_pipeline.providers import location

SUDAN = {"id": "sd", "name": "Sudan", "level": 0, "pCode": "SD", "parent": None}
CHAD = {"id": "tcd", "name": "Chad", "level": 0, "pCode": "TCD", "parent": None}
WEST_DARFUR = {"id": "sd-wd", "name": "West Darfur", "level": 1, "pCode": "SD04", "parent": {"id": "sd"}}
AG_GENEINA = {"id": "sd-wd-ag", "name": "Ag Geneina", "level": 2, "pCode": "SD04115",
              "parent": {"id": "sd-wd"}}
ENNEDI = {"id": "tcd-en", "name": "Ennedi", "level": 1, "pCode": "TCD-EN", "parent": {"id": "tcd"}}

ALL_LOCATIONS = [SUDAN, CHAD, WEST_DARFUR, AG_GENEINA, ENNEDI]


@contextmanager
def locations(rows=None):
    with patch.object(location, "get_locations", return_value=rows if rows is not None else ALL_LOCATIONS):
        location.invalidate_locations_cache()
        yield
    location.invalidate_locations_cache()


def test_an_area_inside_the_declared_country_is_used_as_given():
    with locations():
        assert placement._recordable_area_id(
            SourceArea(district_id="sd-wd-ag", state_id="sd-wd", country_id="sd"), "SD",
        ) == "sd-wd"


def test_an_area_in_another_country_falls_back_to_the_declared_country():
    with locations():
        assert placement._recordable_area_id(
            SourceArea(district_id=None, state_id="tcd-en", country_id="tcd"), "SD",
        ) == "sd"


def test_a_point_in_another_country_with_no_state_falls_back_to_the_declared_country():
    with locations():
        assert placement._recordable_area_id(
            SourceArea(district_id=None, state_id=None, country_id="tcd"), "SD",
        ) == "sd"


def test_no_area_at_all_falls_back_to_the_declared_country():
    with locations():
        assert placement._recordable_area_id(
            SourceArea(district_id=None, state_id=None, country_id=None), "SD",
        ) == "sd"


def test_a_lowercase_declared_country_code_still_matches():
    with locations():
        assert placement._recordable_area_id(
            SourceArea(district_id=None, state_id=None, country_id=None), "sd",
        ) == "sd"


def test_an_unknown_declared_country_has_no_area_to_file_under():
    with locations():
        assert placement._recordable_area_id(
            SourceArea(district_id=None, state_id="tcd-en", country_id="tcd"), "ZZ",
        ) is None


def test_a_country_row_without_a_p_code_is_not_matched():
    with locations([{"id": "sd", "name": "Sudan", "level": 0, "pCode": None, "parent": None}, CHAD, ENNEDI]):
        assert placement._recordable_area_id(
            SourceArea(district_id=None, state_id="tcd-en", country_id="tcd"), "SD",
        ) is None


def test_an_area_whose_country_is_unknown_is_trusted_rather_than_dropped():
    rows = [
        {"id": "sd", "name": "Sudan", "level": 0, "parent": None},
        {"id": "sd-sdr", "name": "South Darfur", "level": 1, "parent": {"id": "sd"}},
    ]
    with locations(rows):
        assert placement._recordable_area_id(
            SourceArea(district_id=None, state_id="sd-sdr", country_id="sd"), "SD",
        ) == "sd-sdr"


def test_a_miss_whose_area_country_is_unknown_still_reaches_the_queue():
    rows = [
        {"id": "sd", "name": "Sudan", "level": 0, "parent": None},
        {"id": "sd-sdr", "name": "South Darfur", "level": 1, "parent": {"id": "sd"}},
    ]
    with locations(rows), patch.object(location, "_coord_miss_reason", return_value="NO_MATCH"):
        miss = placement._miss(
            "Dumayyah camp", None,
            SourceArea(district_id=None, state_id="sd-sdr", country_id="sd"), "SD", None,
        )
    assert miss is not None
    assert miss.area_id == "sd-sdr"


def test_the_area_country_code_mirrors_what_clear_api_compares():
    with locations():
        assert placement._area_country_code("sd-wd-ag") == "SD"
        assert placement._area_country_code("tcd-en") == "TCD"
        assert placement._area_country_code("missing") is None


def test_a_miss_in_another_country_is_recorded_against_the_declared_country():
    with locations(), patch.object(location, "_coord_miss_reason", return_value="NO_MATCH"):
        miss = placement._miss(
            "Adikong", None, SourceArea(district_id=None, state_id=None, country_id="tcd"), "SD", None,
        )
    assert miss is not None
    assert (miss.name, miss.country_code, miss.area_id, miss.reason) == ("Adikong", "SD", "sd", "NO_MATCH")


def test_a_miss_with_no_country_to_file_under_is_dropped_rather_than_sent():
    with locations(), patch.object(location, "_coord_miss_reason", return_value="NO_MATCH"):
        assert placement._miss(
            "Adikong", None, SourceArea(district_id=None, state_id=None, country_id="tcd"), "ZZ", None,
        ) is None


def test_a_name_with_no_miss_reason_is_still_not_a_miss():
    with locations(), patch.object(location, "_coord_miss_reason", return_value=None):
        assert placement._miss(
            "Adikong", None, SourceArea(district_id=None, state_id=None, country_id="tcd"), "SD", None,
        ) is None


def test_an_empty_area_id_is_never_sent():
    with locations(), patch.object(location, "_coord_miss_reason", return_value="NO_MATCH"):
        for area in (
            SourceArea(district_id=None, state_id=None, country_id=None),
            SourceArea(district_id=None, state_id="", country_id=""),
        ):
            miss = placement._miss("Adikong", None, area, "SD", None)
            assert miss is None or miss.area_id
