from unittest.mock import patch

import dagster as dg
import pytest

from clear_pipeline.defs.gx_pipeline import text_placement
from clear_pipeline.defs.gx_pipeline.sources import ACLEDGXSource, DataminrGXSource, Darfur24GXSource
from clear_pipeline.defs.signals import placement
from clear_pipeline.providers import dataminr, geoparser, location
from clear_pipeline.providers.location import PlacedBy, Placement, PlannedLandmark
from clear_pipeline.signals.config import settings


def test_country_placement_does_not_override_location_or_set_district():
    country = Placement(location_id="sudan", placed_by=PlacedBy.COUNTRY, area_id="sudan")
    assert text_placement.resolved_location_id(country) is None
    assert text_placement.district_key(country) is None


def test_none_placement_is_treated_as_unresolved():
    nowhere = Placement(location_id=None, placed_by=PlacedBy.NONE, area_id=None)
    assert text_placement.resolved_location_id(nowhere) is None
    assert text_placement.district_key(nowhere) is None


def test_area_placement_overrides_location_and_resolves_its_district(monkeypatch):
    monkeypatch.setattr(text_placement, "containing_district", {"nyala": "south_darfur"}.get)
    area = Placement(location_id="nyala", placed_by=PlacedBy.AREA_CHOSEN, area_id="nyala")
    assert text_placement.resolved_location_id(area) == "nyala"
    assert text_placement.district_key(area) == "south_darfur"


def test_district_key_is_the_point_district_not_the_search_area(monkeypatch):
    monkeypatch.setattr(text_placement, "containing_district", {"point-123": "real_district"}.get)
    point = Placement(location_id="point-123", placed_by=PlacedBy.POINT, area_id="a_state")
    assert text_placement.resolved_location_id(point) == "point-123"
    assert text_placement.district_key(point) == "real_district"


def test_planned_landmark_falls_back_to_its_containing_area(monkeypatch):
    monkeypatch.setattr(text_placement, "containing_district", {"south_darfur": "south_darfur"}.get)
    landmark = Placement(
        location_id="placeholder", placed_by=PlacedBy.POINT, area_id="south_darfur",
        planned_landmark=PlannedLandmark(name="a-landmark", lat=0.0, lng=0.0, kind="facility"),
    )
    assert text_placement.resolved_location_id(landmark) == "south_darfur"
    assert text_placement.district_key(landmark) == "south_darfur"


def test_refresh_locations_is_best_effort(monkeypatch):
    def boom():
        raise RuntimeError("locations unavailable")

    monkeypatch.setattr(text_placement, "refresh_locations_cache", boom)
    assert text_placement.refresh_locations() is None


def test_district_key_is_best_effort_when_the_lookup_raises(monkeypatch):
    def boom(_location_id):
        raise RuntimeError("locations unavailable")

    monkeypatch.setattr(text_placement, "containing_district", boom)
    point = Placement(location_id="point-123", placed_by=PlacedBy.POINT, area_id="a_state")
    assert text_placement.district_key(point) is None


def test_plan_from_text_is_best_effort(monkeypatch):
    def boom(*args, **kwargs):
        raise RuntimeError("llm unavailable")

    monkeypatch.setattr(text_placement, "locate_from_text", boom)
    assert text_placement.plan_from_text("t", "x", "Sudan", "sd") is None


def test_darfur24_gx_source_places_from_text():
    assert Darfur24GXSource.places_from_text is True
    assert Darfur24GXSource.placement_country == "Sudan"
    assert Darfur24GXSource.placement_country_code == "sd"


def test_containing_district_refreshes_cache_when_a_new_point_is_absent():
    district = {"id": "d2", "name": "Nyala", "level": 2, "parent": {"id": "s1"}}
    before = [district]
    after = [district, {"id": "p4", "level": 4, "parent": {"id": "d2"}}]
    location.invalidate_locations_cache()
    with patch.object(location, "get_locations", side_effect=[before, after]) as m:
        assert location.containing_district("p4") == "d2"
        assert m.call_count == 2
    location.invalidate_locations_cache()


def test_containing_district_does_not_refetch_when_the_point_is_present():
    rows = [
        {"id": "d2", "level": 2, "parent": {"id": "s1"}},
        {"id": "p4", "level": 4, "parent": {"id": "d2"}},
    ]
    location.invalidate_locations_cache()
    with patch.object(location, "get_locations", side_effect=[rows]) as m:
        assert location.containing_district("p4") == "d2"
        assert m.call_count == 1
    location.invalidate_locations_cache()


def test_plan_from_source_point_is_best_effort(monkeypatch):
    def boom(*args, **kwargs):
        raise RuntimeError("gazetteer unavailable")

    monkeypatch.setattr(settings, "placement_flow_country_codes", "sd")
    monkeypatch.setattr(text_placement, "place_signal", boom)
    assert text_placement.plan_from_source_point("t", "x", "Sudan", (12.0, 24.9), country_code="sd") is None


def test_plan_from_source_point_passes_the_source_point_and_derives_the_code(monkeypatch):
    captured = {}

    def fake_place_signal(title, text, country, **kwargs):
        captured.update(kwargs)
        captured["country"] = country
        return Placement(location_id="src", placed_by=PlacedBy.SOURCE_KEPT, area_id="state")

    monkeypatch.setattr(settings, "placement_flow_country_codes", "sd")
    monkeypatch.setattr(text_placement, "place_signal", fake_place_signal)
    monkeypatch.setattr(text_placement.geoparser, "country_from_coords", lambda lat, lng: "sd")
    out = text_placement.plan_from_source_point("t", "x", "Sudan", (12.0, 24.9))
    assert out is not None and out.placed_by is PlacedBy.SOURCE_KEPT
    assert captured["source_point"] == (12.0, 24.9)
    assert captured["country_code"] == "sd"
    assert captured["country"] == "Sudan"


def test_plan_from_source_point_keeps_the_point_when_the_country_is_not_in_the_flow(monkeypatch):
    def fake_place_signal(*args, **kwargs):
        raise AssertionError("place_signal must not run for a country outside the flow")

    monkeypatch.setattr(settings, "placement_flow_country_codes", "sd")
    monkeypatch.setattr(text_placement, "place_signal", fake_place_signal)
    out = text_placement.plan_from_source_point(
        "t", "x", "Afghanistan", (34.5, 69.2), country_code="af", source_location_id="pt-1",
    )
    assert out is not None and out.placed_by is PlacedBy.SOURCE_KEPT
    assert out.location_id == "pt-1"
    assert text_placement.resolved_location_id(out) is None


def test_plan_from_coarse_point_keeps_text_inside_the_points_state(monkeypatch):
    monkeypatch.setattr(settings, "placement_flow_country_codes", "sd")
    monkeypatch.setattr(
        text_placement, "locate_from_text",
        lambda *a, **k: Placement(location_id="town-1", placed_by=PlacedBy.ALIAS, area_id="state-1"),
    )
    monkeypatch.setattr(text_placement, "state_at", lambda lat, lng: "state-1")
    monkeypatch.setattr(text_placement, "state_of", lambda loc: "state-1")
    out = text_placement.plan_from_coarse_point("t", "x", "Sudan", (12.0, 24.9), country_code="sd")
    assert out is not None
    assert text_placement.resolved_location_id(out) == "town-1"


def test_plan_from_coarse_point_rejects_text_outside_the_points_state(monkeypatch):
    monkeypatch.setattr(settings, "placement_flow_country_codes", "sd")
    monkeypatch.setattr(
        text_placement, "locate_from_text",
        lambda *a, **k: Placement(location_id="town-2", placed_by=PlacedBy.ALIAS, area_id="state-2"),
    )
    monkeypatch.setattr(text_placement, "state_at", lambda lat, lng: "state-1")
    monkeypatch.setattr(text_placement, "state_of", lambda loc: "state-2")
    out = text_placement.plan_from_coarse_point("t", "x", "Sudan", (12.0, 24.9), country_code="sd")
    assert out is not None and out.placed_by is PlacedBy.SOURCE_KEPT
    assert text_placement.resolved_location_id(out) is None


def test_plan_from_coarse_point_keeps_the_point_when_the_state_is_unknown(monkeypatch):
    monkeypatch.setattr(settings, "placement_flow_country_codes", "sd")
    monkeypatch.setattr(
        text_placement, "locate_from_text",
        lambda *a, **k: Placement(location_id="town-9", placed_by=PlacedBy.ALIAS, area_id="state-9"),
    )
    monkeypatch.setattr(text_placement, "state_at", lambda lat, lng: None)
    monkeypatch.setattr(text_placement, "state_of", lambda loc: "state-9")
    out = text_placement.plan_from_coarse_point("t", "x", "Sudan", (12.0, 24.9), country_code="sd")
    assert out is not None and out.placed_by is PlacedBy.SOURCE_KEPT
    assert text_placement.resolved_location_id(out) is None


def test_plan_from_coarse_point_keeps_the_point_when_the_country_is_not_in_the_flow(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("text placement must not run for a country outside the flow")

    monkeypatch.setattr(settings, "placement_flow_country_codes", "sd")
    monkeypatch.setattr(text_placement, "locate_from_text", boom)
    out = text_placement.plan_from_coarse_point("t", "x", "Afghanistan", (34.5, 69.2), country_code="af")
    assert out is not None and out.placed_by is PlacedBy.SOURCE_KEPT
    assert text_placement.resolved_location_id(out) is None


def test_acled_gx_source_places_from_its_source_point_stopped():
    assert ACLEDGXSource.places_from_source_point is True
    assert getattr(ACLEDGXSource, "placement_country", None) is None
    assert ACLEDGXSource.poll_default_status is dg.DefaultSensorStatus.STOPPED
    assert ACLEDGXSource.poll_interval_minutes == settings.acled_poll_interval_minutes


def test_acled_trusts_a_precise_source_point_and_reads_its_country():
    signal_input = {"lat": 12.0, "lng": 24.9, "rawData": {"geo_precision": "1", "country": "Sudan"}}
    source = ACLEDGXSource()
    assert source.placement_source_point(signal_input) == (12.0, 24.9)
    assert source.placement_locale(signal_input) == ("Sudan", None)


def test_acled_without_a_country_or_coords_has_no_locale_and_no_point():
    source = ACLEDGXSource()
    assert source.placement_locale({"rawData": {}}) == (None, None)
    assert source.placement_locale({}) == (None, None)
    assert source.placement_source_point({"rawData": {}}) is None


def test_acled_drops_a_coarse_source_point():
    source = ACLEDGXSource()
    base = {"lat": 12.0, "lng": 24.9}
    assert source.placement_source_point({**base, "rawData": {"geo_precision": "2"}}) is None
    assert source.placement_source_point({**base, "rawData": {"geo_precision": "3"}}) is None
    assert source.placement_source_point({**base, "rawData": {}}) is None
    assert source.placement_source_point({**base, "rawData": {"geo_precision": "x"}}) is None


def test_acled_without_coordinates_has_no_source_point():
    source = ACLEDGXSource()
    assert source.placement_source_point({"rawData": {"geo_precision": "1"}}) is None
    assert source.placement_source_point({"lat": 12.0, "rawData": {"geo_precision": "1"}}) is None


def test_dataminr_gx_source_places_from_its_source_point_stopped():
    assert DataminrGXSource.places_from_source_point is True
    assert getattr(DataminrGXSource, "placement_country", None) is None
    assert DataminrGXSource.poll_default_status is dg.DefaultSensorStatus.STOPPED
    assert DataminrGXSource.poll_interval_minutes == settings.dataminr_poll_interval_minutes


def test_dataminr_trusts_a_tight_radius_and_reads_country_from_its_point(monkeypatch):
    monkeypatch.setattr(placement, "country_at", lambda lat, lng: ("Sudan", "sd"))
    source = DataminrGXSource()
    signal_input = {
        "lat": 12.0, "lng": 24.9,
        "rawData": {"estimatedEventLocation": {"probabilityRadius": 5.0}},
    }
    assert source.placement_source_point(signal_input) == (12.0, 24.9)
    assert source.placement_locale(signal_input) == ("Sudan", "sd")


def test_dataminr_locale_is_empty_when_the_point_is_outside_every_configured_country(monkeypatch):
    monkeypatch.setattr(placement, "country_at", lambda lat, lng: None)
    source = DataminrGXSource()
    signal_input = {"lat": 13.47, "lng": 22.2, "rawData": {"estimatedEventLocation": {"probabilityRadius": 3.0}}}
    assert source.placement_locale(signal_input) == (None, None)


def test_dataminr_drops_a_wide_missing_or_unparseable_radius():
    source = DataminrGXSource()
    base = {"lat": 12.0, "lng": 24.9}
    wide = {**base, "rawData": {"estimatedEventLocation": {"probabilityRadius": 25.0}}}
    assert source.placement_source_point(wide) is None
    missing = {**base, "rawData": {"estimatedEventLocation": {}}}
    assert source.placement_source_point(missing) is None
    no_loc = {**base, "rawData": {}}
    assert source.placement_source_point(no_loc) is None
    unparseable = {**base, "rawData": {"estimatedEventLocation": {"probabilityRadius": "abc"}}}
    assert source.placement_source_point(unparseable) is None


def test_dataminr_trusted_radius_rejects_negative_and_non_finite_values():
    from pydantic import ValidationError

    from clear_pipeline.signals.config import Settings

    for bad in (-1.0, float("nan"), float("inf")):
        with pytest.raises(ValidationError):
            Settings(dataminr_trusted_radius_km=bad)


def test_dataminr_without_coordinates_has_no_source_point():
    source = DataminrGXSource()
    raw = {"rawData": {"estimatedEventLocation": {"probabilityRadius": 1.0}}}
    assert source.placement_source_point(raw) is None
    assert source.placement_source_point({"lat": 12.0, **raw}) is None


def test_dataminr_mark_seen_writes_the_provider_seen_set(monkeypatch):
    calls = []
    monkeypatch.setattr(dataminr, "mark_seen", lambda alert_id: calls.append(alert_id))
    DataminrGXSource().mark_seen("alert-123")
    assert calls == ["alert-123"]


def test_country_name_from_coords_maps_the_configured_code(monkeypatch):
    monkeypatch.setattr(geoparser, "country_from_coords", lambda lat, lng: "sd")
    assert geoparser.country_name_from_coords(12.0, 24.9) == "Sudan"
    monkeypatch.setattr(geoparser, "country_from_coords", lambda lat, lng: None)
    assert geoparser.country_name_from_coords(None, None) is None


def test_district_key_uses_a_source_kept_points_area(monkeypatch):
    monkeypatch.setattr(text_placement, "containing_district", {"nyala": "south_darfur"}.get)
    kept = Placement(location_id=None, placed_by=PlacedBy.SOURCE_KEPT, area_id="nyala")
    assert text_placement.resolved_location_id(kept) is None
    assert text_placement.district_key(kept) == "south_darfur"


def test_country_code_at_is_derived_and_best_effort(monkeypatch):
    monkeypatch.setattr(text_placement.geoparser, "country_from_coords", lambda lat, lng: "sd")
    assert text_placement.country_code_at(12.0, 24.9) == "sd"
    assert text_placement.country_code_at(None, 24.9) is None

    def boom(lat, lng):
        raise RuntimeError("no gazetteer")

    monkeypatch.setattr(text_placement.geoparser, "country_from_coords", boom)
    assert text_placement.country_code_at(12.0, 24.9) is None


def test_darfur24_placement_text_uses_full_article_past_the_display_cutoff():
    place = "Tawila"
    raw_html = "<p>" + ("x " * 400) + place + " and more</p>"
    signal_input = {"description": "x " * 200, "rawData": {"description": raw_html}}
    text = Darfur24GXSource().placement_text(signal_input)
    assert text is not None
    assert place in text
    assert len(text) > 500
