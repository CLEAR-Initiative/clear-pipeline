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
from clear_pipeline.providers import clear_api
from clear_pipeline.providers.location import ChallengeProposal, GeocodeMiss, OtherSite, Placement, PlacedBy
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
        patch.object(stages, "file_signal_location_challenge_from_pipeline", api.file_challenge),
        patch.object(stages, "set_signal_other_sites", api.set_other_sites),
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


# ── 3. A place in a different state files a Location challenge ─────────────


def test_a_place_in_another_state_files_a_challenge_and_keeps_the_point():
    placed = Placement(location_id="pt-src", placed_by=PlacedBy.SOURCE_KEPT,
                       challenge=ChallengeProposal(lat=14.2, lng=24.66, name="Kutum"))
    with drain(placed) as (api, _):
        row = stages._place_in_flow(VIEW, _row())
    api.update_signal_location.assert_not_called()
    kwargs = api.file_challenge.call_args.kwargs
    assert (kwargs["signal_id"], kwargs["proposed_lat"], kwargs["proposed_lng"], kwargs["proposed_name"]) == (
        "sig-1", 14.2, 24.66, "Kutum")
    assert row["generalLocation"] == POINT


def test_a_failed_challenge_does_not_fail_the_drain():
    placed = Placement(location_id="pt-src", placed_by=PlacedBy.SOURCE_KEPT,
                       challenge=ChallengeProposal(lat=14.2, lng=24.66, name="Kutum"))
    with drain(placed) as (api, _):
        api.file_challenge.side_effect = RuntimeError("clear-api 500")
        row = stages._place_in_flow(VIEW, _row())
    assert row["generalLocation"] == POINT


def test_a_clear_api_without_the_challenge_mutation_is_asked_once():
    error = clear_api.ClearApiError('Cannot query field "fileSignalLocationChallengeFromPipeline" on type "Mutation".')
    with (
        patch.object(clear_api, "_file_challenge_supported", True),
        patch.object(clear_api, "_execute", side_effect=error) as execute,
    ):
        first = clear_api.file_signal_location_challenge_from_pipeline(signal_id="s", proposed_lat=1, proposed_lng=2)
        second = clear_api.file_signal_location_challenge_from_pipeline(signal_id="s", proposed_lat=1, proposed_lng=2)
    assert first is None and second is None and execute.call_count == 1


# ── 4. Other sites are written ──────────────────────────────────────────────


def test_the_other_sites_are_written_after_the_primary_location():
    placed = Placement(location_id="l4-airport", placed_by=PlacedBy.POINT,
                       other_sites=(OtherSite(name="Dumayyah camp", location_id="loc-camp"),))
    with drain(placed) as (api, _):
        stages._place_in_flow(VIEW, _row())
    api.set_other_sites.assert_called_once_with(
        signal_id="sig-1", sites=[{"locationId": "loc-camp", "name": "Dumayyah camp"}])
    names = [c[0] for c in api.mock_calls if c[0] in ("update_signal_location", "set_other_sites")]
    assert names == ["update_signal_location", "set_other_sites"]


def test_no_other_site_writes_an_empty_set():
    with drain(Placement(location_id="pt-src", placed_by=PlacedBy.SOURCE_KEPT)) as (api, _):
        stages._place_in_flow(VIEW, _row())
    api.set_other_sites.assert_called_once_with(signal_id="sig-1", sites=[])


def test_a_failed_sites_write_does_not_fail_the_drain():
    placed = Placement(location_id="l4-airport", placed_by=PlacedBy.POINT,
                       other_sites=(OtherSite(name="Kass", location_id="l4-kass"),))
    with drain(placed) as (api, _):
        api.set_other_sites.side_effect = RuntimeError("clear-api 500")
        row = stages._place_in_flow(VIEW, _row())
    assert row["generalLocation"]["id"] == "l4-airport"


def test_a_clear_api_without_the_sites_mutation_is_asked_once():
    error = clear_api.ClearApiError('Cannot query field "setSignalOtherSites" on type "Mutation".')
    with (
        patch.object(clear_api, "_set_other_sites_supported", True),
        patch.object(clear_api, "_execute", side_effect=error) as execute,
    ):
        first = clear_api.set_signal_other_sites(signal_id="s", sites=[])
        second = clear_api.set_signal_other_sites(signal_id="s", sites=[])
    assert first is False and second is False and execute.call_count == 1


# ── 5. In an outage a signal with a source point still drains ──────────────


def test_when_the_model_is_down_a_signal_with_a_source_point_drains_at_it():
    down = location.LLMUnavailableError("Place names: model down")
    with (
        patch.object(settings, "placement_flow_country_codes", "sd"),
        patch.object(location, "get_locations", return_value=[SUDAN, NYALA]),
        patch.object(clear_api, "location_placement", return_value={"id": "sd-nyala", "level": 2,
                                                                      "ancestorIds": ["sd"]}),
        patch.object(location, "named_places", side_effect=down),
        patch.object(stages, "update_signal_location") as update,
        patch.object(stages, "set_signal_other_sites"),
        patch.object(stages, "record_unresolved_place_name") as record,
    ):
        location.invalidate_locations_cache()
        row = stages._place_in_flow(VIEW, _row())
    location.invalidate_locations_cache()
    update.assert_not_called()
    record.assert_not_called()
    assert row["generalLocation"] == POINT


def test_when_clear_api_cannot_list_locations_the_source_point_stays():
    with (
        patch.object(settings, "placement_flow_country_codes", "sd"),
        patch.object(location, "get_locations", side_effect=clear_api.ClearApiError("502")),
    ):
        location.invalidate_locations_cache()
        placed = placement.place_drained_signal(_row(), "title", "text")
    location.invalidate_locations_cache()
    assert placed.placed_by is PlacedBy.SOURCE_KEPT and placed.location_id == "pt-src"


def test_a_signal_with_a_source_point_is_not_held_while_the_locator_is_down():
    with patch.object(settings, "placement_flow_country_codes", "sd"):
        assert stages._needs_locating(_row()) is False


# ── 6. Text-only connectors use the same path ───────────────────────────────


def test_a_text_only_connector_uses_place_signal_for_an_enabled_country():
    placed = Placement(location_id="sd-ndr", placed_by=PlacedBy.AREA_CHOSEN)
    with (
        patch.object(settings, "placement_flow_country_codes", "sd"),
        patch.object(placement, "place_signal", return_value=placed) as flow,
        patch.object(location, "locate_in_country") as today,
    ):
        got = placement.locate_from_text("t", "text", "Sudan", country_code="SD")
    assert got is placed and flow.call_args.kwargs == {"country_code": "sd", "plan": False}
    today.assert_not_called()


def test_a_text_only_connector_keeps_the_locator_of_today_when_the_setting_is_empty():
    with (
        patch.object(settings, "placement_flow_country_codes", ""),
        patch.object(placement, "place_signal") as flow,
        patch.object(location, "locate_in_country", return_value="today") as today,
    ):
        assert placement.locate_from_text("t", "text", "Sudan", country_code="sd") == "today"
    flow.assert_not_called()
    today.assert_called_once()


def test_a_text_only_signal_writes_its_other_sites():
    connector = stages.CONNECTORS_BY_SOURCE[settings.sudan_war_x_source_name]
    placed = Placement(location_id="l4-kutum", placed_by=PlacedBy.POINT,
                       other_sites=(OtherSite(name="Tawila", location_id="l4-tawila"),))
    row = _row(source={"name": settings.sudan_war_x_source_name}, generalLocation=None)
    with (
        patch.object(type(connector), "locate", return_value=placed),
        patch.object(stages, "update_signal_location", return_value={"generalLocation": {"id": "l4-kutum"}}),
        patch.object(stages, "set_signal_other_sites") as sites,
        patch.object(stages, "record_unresolved_place_name"),
    ):
        stages._locate_if_unplaced(connector, VIEW, row)
    sites.assert_called_once_with(signal_id="sig-1", sites=[{"locationId": "l4-tawila", "name": "Tawila"}])


def test_a_country_only_alert_takes_the_text_only_path():
    from shapely.geometry import box

    country_row = _row(generalLocation={"id": "sd", "name": "Sudan", "level": 0, "ancestorIds": []})
    placed = Placement(location_id="sd-ndr", placed_by=PlacedBy.AREA_CHOSEN)
    with (
        patch.object(settings, "placement_flow_country_codes", "sd"),
        patch.object(location, "_area_shape", return_value=box(22.0, 8.0, 38.0, 22.0)),
        patch.object(placement, "place_signal", return_value=placed) as flow,
    ):
        got = placement.place_drained_signal(country_row, "t", "text")
    assert got is placed and "source_point" not in flow.call_args.kwargs
    # Never held: a held head of a source queue would stop signals with coordinates.
    assert stages._needs_locating(country_row) is False


def test_in_an_outage_a_country_only_alert_drains_at_its_country():
    country_row = _row(generalLocation={"id": "sd", "name": "Sudan", "level": 0, "ancestorIds": []})
    with (
        patch.object(settings, "placement_flow_country_codes", "sd"),
        patch.object(location, "_area_shape", side_effect=clear_api.ClearApiError("502")),
        patch.object(stages, "update_signal_location") as update,
        patch.object(stages, "set_signal_other_sites"),
    ):
        placed = placement.place_drained_signal(country_row, "t", "text")
        row = stages._place_in_flow(VIEW, country_row)
    assert placed.placed_by is PlacedBy.COUNTRY and placed.location_id == "sd"
    update.assert_not_called()
    assert row["generalLocation"]["id"] == "sd"
