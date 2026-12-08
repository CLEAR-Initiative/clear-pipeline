"""Tests for the grouping key: a Signal joins an active event only when both
are in the same admin-2 district and share the same level-3 type (the primary
glide code), not merely the same level-2 type."""

import pytest

from clear_pipeline.providers import event as ev

DISTRICT = {"id": "d1", "level": 2, "ancestorIds": []}
OTHER_DISTRICT = {"id": "d2", "level": 2, "ancestorIds": []}


@pytest.fixture(autouse=True)
def _no_location_lookups(monkeypatch):
    monkeypatch.setattr(ev, "_admin2_cache", {})
    monkeypatch.setattr(ev, "_level_cache", {})


def _event(types, location=DISTRICT):
    return {"id": "evt", "types": types, "generalLocation": location}


class TestEventMatches:
    def test_same_district_and_level_3_type_matches(self):
        assert ev._event_matches(_event(["rs"]), "d1", "rs")

    def test_same_level_2_but_other_level_3_type_does_not_match(self):
        # Air / drone strike and shelling are both "explosions / remote violence".
        assert not ev._event_matches(_event(["rm"]), "d1", "rs")

    def test_level_3_names_that_repeat_across_level_1_do_not_match(self):
        # "other" is the level-3 name of both `po` (conflict) and `ot` (natural hazard).
        assert not ev._event_matches(_event(["po"]), "d1", "ot")

    def test_other_district_does_not_match(self):
        assert not ev._event_matches(_event(["rs"], OTHER_DISTRICT), "d1", "rs")

    def test_only_the_primary_type_is_compared(self):
        assert not ev._event_matches(_event(["rm", "rs"]), "d1", "rs")

    def test_event_without_types_does_not_match(self):
        assert not ev._event_matches(_event([]), "d1", "rs")
