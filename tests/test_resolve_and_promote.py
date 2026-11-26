"""The shared geocode-and-promote primitive (C-1636). Both resolution paths —
the text locator and the coord-anchored enrichment — call `resolve_and_promote`
with a `Constraint`; these tests pin the branch logic (alias reuse, the L4
promote, the area-name guard, miss recording) and the two constraints' behaviour
differences. `geocode_place_name` / `find_or_create_landmark_l4` are stubbed."""

from contextlib import ExitStack, contextmanager
from types import SimpleNamespace
from unittest.mock import patch

from clear_pipeline.providers import location
from clear_pipeline.providers.location import (
    PlacedBy,
    WithinArea,
    resolve_and_promote,
)


def _geo(location_id=None, lat=11.5, lng=28.5, kind="geonames:PPL"):
    """A stand-in GeoparseResult: the attributes the primitive reads."""
    return SimpleNamespace(location_id=location_id, lat=lat, lng=lng, kind=kind)


@contextmanager
def _within(**over):
    """Patch the helpers used on the WithinArea path. Defaults: a usable area,
    no Arabic lookup, the name is not an area's own, the gazetteer knows nothing."""
    defaults = {
        "_area_shape": object(),            # non-None → "has geometry"
        "arabic_lookup_applies": False,
        "_may_share_an_areas_name": False,
        "gazetteer_names_area": False,
        "gazetteer_knows": False,
    }
    defaults.update(over)
    with ExitStack() as stack:
        stack.enter_context(patch.object(location, "_area_shape", return_value=defaults["_area_shape"]))
        stack.enter_context(patch.object(location, "arabic_lookup_applies", return_value=defaults["arabic_lookup_applies"]))
        stack.enter_context(patch.object(location, "_may_share_an_areas_name", return_value=defaults["_may_share_an_areas_name"]))
        stack.enter_context(patch.object(location, "gazetteer_names_area", return_value=defaults["gazetteer_names_area"]))
        stack.enter_context(patch.object(location, "gazetteer_knows", return_value=defaults["gazetteer_knows"]))
        yield


# ── WithinArea (text path) ───────────────────────────────────────────────────
def test_within_area_promotes_a_point_inside_the_area():
    with (
        _within(),
        patch.object(location, "geocode_place_name", return_value=_geo()),
        patch.object(location, "find_or_create_landmark_l4", return_value={"locationId": "L4-1"}) as l4,
    ):
        got = resolve_and_promote("Al Dibab", country_code="SD", constraint=WithinArea("sd-wk"))
    assert got.location_id == "L4-1" and got.placed_by is PlacedBy.POINT and got.miss is None
    # The text path promotes WITHOUT source coords (the area check already validated it).
    _, kwargs = l4.call_args
    assert "source_lat" not in kwargs and "source_lng" not in kwargs


def test_within_area_reuses_a_place_alias_without_a_second_landmark():
    with (
        _within(),
        patch.object(location, "geocode_place_name", return_value=_geo(location_id="alias-7")),
        patch.object(location, "find_or_create_landmark_l4") as l4,
    ):
        got = resolve_and_promote("Al-Laeit", country_code="SD", constraint=WithinArea("sd-wk"))
    assert got.location_id == "alias-7" and got.placed_by is PlacedBy.ALIAS
    l4.assert_not_called()


def test_within_area_no_geometry_cannot_confirm():
    with (
        _within(_area_shape=None),
        patch.object(location, "geocode_place_name") as geocode,
    ):
        got = resolve_and_promote("Al Dibab", country_code="SD", constraint=WithinArea("sd-wk"))
    assert got.location_id is None and got.placed_by is PlacedBy.NONE
    geocode.assert_not_called()


def test_within_area_a_name_that_is_an_areas_own_gets_no_point():
    with (
        _within(_may_share_an_areas_name=True, gazetteer_names_area=True),
        patch.object(location, "geocode_place_name", return_value=_geo()),
        patch.object(location, "find_or_create_landmark_l4") as l4,
    ):
        got = resolve_and_promote("Kassala", country_code="SD", constraint=WithinArea("sd-ka"))
    assert got.placed_by is PlacedBy.NONE and got.miss is None
    l4.assert_not_called()


def test_within_area_records_an_outside_area_miss():
    with (
        _within(gazetteer_knows=True),
        patch.object(location, "geocode_place_name", return_value=None),
    ):
        got = resolve_and_promote("Kadugli", country_code="SD", constraint=WithinArea("sd-wk"))
    assert got.location_id is None and got.placed_by is PlacedBy.NONE
    assert got.miss is not None
    assert got.miss.reason == "OUTSIDE_AREA" and got.miss.area_id == "sd-wk" and got.miss.name == "Kadugli"


def test_within_area_records_a_no_match_miss():
    with (
        _within(gazetteer_knows=False),
        patch.object(location, "geocode_place_name", return_value=None),
    ):
        got = resolve_and_promote("Nowhere", country_code="SD", constraint=WithinArea("sd-wk"))
    assert got.miss is not None and got.miss.reason == "NO_MATCH"


def test_a_promote_that_gives_no_location_is_a_miss():
    # find_or_create returns no id (or aborts): the point was found inside the
    # area but could not be stored, so the name is a NO_MATCH miss.
    with (
        _within(),
        patch.object(location, "geocode_place_name", return_value=_geo()),
        patch.object(location, "find_or_create_landmark_l4", return_value={"abortedReason": "x"}),
    ):
        got = resolve_and_promote("Al Dibab", country_code="SD", constraint=WithinArea("sd-wk"))
    assert got.location_id is None and got.placed_by is PlacedBy.NONE
    assert got.miss is not None and got.miss.reason == "NO_MATCH"
