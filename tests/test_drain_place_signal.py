"""The drain places signals with place_signal (Exponential #1692).

One test for each write that follows a Placement: the primary location, the
other sites, the unknown names and the challenge, and the outage case. The
Placement comes from a stub of ``place_signal``: its rules are tested in
``test_place_signal.py``. With ``placement_flow_country_codes`` empty the
drain does what it did before.
"""

from __future__ import annotations

from contextlib import contextmanager
from unittest.mock import MagicMock, patch

from clear_pipeline.defs.signals import placement, stages
from clear_pipeline.defs.signals.connectors import SignalView
from clear_pipeline.providers import location, signal
from clear_pipeline.providers.location import GeocodeMiss, Placement, PlacedBy
from clear_pipeline.signals.config import settings

SUDAN = {"id": "sd", "name": "Sudan", "level": 0, "parent": None}
NYALA = {"id": "sd-nyala", "name": "Nyala", "level": 2, "parent": {"id": "sd"}}

#: A Dataminr signal at its source point in Nyala.
POINT = {"id": "pt-src", "name": "Point 12.0, 24.9", "level": 4, "ancestorIds": ["sd-nyala", "sd"],
         "geometry": {"type": "Point", "coordinates": [24.9, 12.0]}, "pointType": "gps"}


def _row(**overrides) -> dict:
    row = {"id": "sig-1", "source": {"name": "dataminr"}, "generalLocation": POINT,
           "originLocation": None, "destinationLocation": None, "locationCorrectedAt": None}
    row.update(overrides)
    return row


VIEW = SignalView(external_id="dm-1", timestamp="2026-11-20T10:00:00Z", title="Airstrikes around the airport in Nyala",
                  description="text")


@contextmanager
def drain(placed: Placement | None, *, countries: str = "sd"):
    """The drain's clear-api writes, recorded, with place_signal stubbed."""
    api = MagicMock()
    api.update_signal_location.side_effect = lambda sid, loc: {"generalLocation": {"id": loc, "name": loc}}
    stub = MagicMock(return_value=placed)
    with (
        patch.object(settings, "placement_flow_country_codes", countries),
        patch.object(location, "get_locations", return_value=[SUDAN, NYALA]),
        patch.object(placement, "place_signal", stub),
        patch.object(stages, "update_signal_location", api.update_signal_location),
        patch.object(stages, "record_unresolved_place_name", api.record_unresolved_place_name),
        patch.object(stages, "get_signal_location", api.get_signal_location),
    ):
        location.invalidate_locations_cache()
        yield api, stub
    location.invalidate_locations_cache()


# ── 1. A Dataminr signal with a source point drains through place_signal ────


def test_a_signal_with_a_source_point_in_an_enabled_country_is_placed_by_place_signal():
    placed = Placement(location_id="l4-airport", placed_by=PlacedBy.POINT, resolved_name="Nyala Airport")
    with drain(placed) as (api, stub):
        row = stages._place_in_flow(VIEW, _row())
    args, kwargs = stub.call_args
    assert args[2] == "Sudan" and kwargs["country_code"] == "sd"
    assert kwargs["source_point"] == (12.0, 24.9) and kwargs["source_location_id"] == "pt-src"
    api.update_signal_location.assert_called_once_with("sig-1", "l4-airport")
    assert row["generalLocation"]["id"] == "l4-airport"


def test_a_kept_source_point_writes_no_location():
    with drain(Placement(location_id="pt-src", placed_by=PlacedBy.SOURCE_KEPT)) as (api, _):
        row = stages._place_in_flow(VIEW, _row())
    api.update_signal_location.assert_not_called()
    assert row["generalLocation"] == POINT


def test_with_the_setting_empty_the_drain_does_not_change():
    with drain(Placement(location_id="l4-airport", placed_by=PlacedBy.POINT), countries="") as (api, stub):
        row = stages._place_in_flow(VIEW, _row())
    stub.assert_not_called()
    api.update_signal_location.assert_not_called()
    assert row == _row()


def test_a_country_not_in_the_setting_is_left_alone():
    with drain(Placement(location_id="l4-x", placed_by=PlacedBy.POINT), countries="af") as (api, stub):
        stages._place_in_flow(VIEW, _row())
    stub.assert_not_called()


def test_a_location_a_person_decided_is_left_alone():
    with drain(Placement(location_id="l4-x", placed_by=PlacedBy.POINT)) as (api, stub):
        stages._place_in_flow(VIEW, _row(locationCorrectedAt="2026-11-27T10:00:00Z"))
    stub.assert_not_called()


def test_the_builders_write_no_geoparser_point_for_an_enabled_country():
    hit = MagicMock(candidate="Nyala Airport", lat=12.05, lng=24.95, kind="landmark", field="title",
                    importance=0.5)
    with (
        patch.object(settings, "placement_flow_country_codes", "sd"),
        patch.object(signal, "geoparse_signal", return_value=hit),
        patch.object(signal, "geoparse_to_dict", return_value={"candidate": "Nyala Airport"}),
        patch.object(signal, "find_or_create_landmark_l4") as promote,
    ):
        data = {"lat": 12.0, "lng": 24.9}
        signal.enrich_with_geoparser(data, title="Airport", description=None, promote=True)
    promote.assert_not_called()
    assert "locationId" not in data and data["geoparsedData"] == {"candidate": "Nyala Airport"}


# ── 2. Unknown names go to Inbox -> Places for sources with coordinates ────


def test_each_unknown_name_goes_to_the_queue_for_a_signal_with_coordinates():
    miss = GeocodeMiss("Dumayyah camp", None, "SD", "sd-sdr", "NO_MATCH")
    placed = Placement(location_id="pt-src", placed_by=PlacedBy.SOURCE_KEPT, misses=(miss,))
    with drain(placed) as (api, _):
        api.record_unresolved_place_name.return_value = {"status": "OPEN"}
        stages._place_in_flow(VIEW, _row())
    api.record_unresolved_place_name.assert_called_once_with(
        signal_id="sig-1", name="Dumayyah camp", name_ar=None, country_code="SD",
        area_location_id="sd-sdr", reason="NO_MATCH",
    )
    api.get_signal_location.assert_not_called()


def test_a_name_a_person_already_aliased_moves_the_signal_before_grouping():
    miss = GeocodeMiss("Dumayyah camp", None, "SD", "sd-sdr", "NO_MATCH")
    placed = Placement(location_id="pt-src", placed_by=PlacedBy.SOURCE_KEPT, misses=(miss,))
    with drain(placed) as (api, _):
        api.record_unresolved_place_name.return_value = {"status": "RESOLVED"}
        api.get_signal_location.return_value = {"id": "loc-camp", "name": "Dumayyah camp"}
        row = stages._place_in_flow(VIEW, _row())
    assert row["generalLocation"]["id"] == "loc-camp"


def test_a_failed_queue_write_does_not_fail_the_drain():
    miss = GeocodeMiss("Dumayyah camp", None, "SD", "sd-sdr", "NO_MATCH")
    placed = Placement(location_id="l4-airport", placed_by=PlacedBy.POINT, misses=(miss,))
    with drain(placed) as (api, _):
        api.record_unresolved_place_name.side_effect = RuntimeError("clear-api 500")
        row = stages._place_in_flow(VIEW, _row())
    assert row["generalLocation"]["id"] == "l4-airport"
