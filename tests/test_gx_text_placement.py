"""C-2174: the shared GX text-placement helper."""

from clear_pipeline.defs.gx_pipeline import text_placement
from clear_pipeline.defs.gx_pipeline.sources import Darfur24GXSource
from clear_pipeline.providers.location import PlacedBy, Placement, PlannedLandmark


def test_country_placement_does_not_override_location_or_set_district():
    # The placer only reached the country L0 row — keep the existing fallback.
    country = Placement(location_id="sudan", placed_by=PlacedBy.COUNTRY, area_id="sudan")
    assert text_placement.resolved_location_id(country) is None
    assert text_placement.district_key(country) is None


def test_none_placement_is_treated_as_unresolved():
    nowhere = Placement(location_id=None, placed_by=PlacedBy.NONE, area_id=None)
    assert text_placement.resolved_location_id(nowhere) is None
    assert text_placement.district_key(nowhere) is None


def test_area_placement_overrides_location_and_sets_district():
    area = Placement(location_id="nyala", placed_by=PlacedBy.AREA_CHOSEN, area_id="nyala")
    assert text_placement.resolved_location_id(area) == "nyala"
    assert text_placement.district_key(area) == "nyala"


def test_planned_landmark_falls_back_to_its_containing_area():
    # plan=True returns a point as a planned_landmark under a placeholder id; we
    # have not promoted it (a write), so use the real containing area.
    landmark = Placement(
        location_id="placeholder", placed_by=PlacedBy.POINT, area_id="south_darfur",
        planned_landmark=PlannedLandmark(name="a-landmark", lat=0.0, lng=0.0, kind="facility"),
    )
    assert text_placement.resolved_location_id(landmark) == "south_darfur"
    assert text_placement.district_key(landmark) == "south_darfur"


def test_plan_from_text_is_best_effort(monkeypatch):
    # An LLM/gazetteer outage must not escape — the caller keeps the signal's
    # existing location and the batch continues.
    def boom(*args, **kwargs):
        raise RuntimeError("llm unavailable")

    monkeypatch.setattr(text_placement, "locate_from_text", boom)
    assert text_placement.plan_from_text("t", "x", "Sudan", "sd") is None


def test_darfur24_gx_source_places_from_text():
    assert Darfur24GXSource.places_from_text is True
    assert Darfur24GXSource.placement_country == "Sudan"
    assert Darfur24GXSource.placement_country_code == "sd"
