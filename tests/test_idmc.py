"""Unit tests for IDMC IDU's signal building (`build_idmc_signal_input`) and
the update-payload adapter (`build_signal_content_update`). Plain dict
fixtures, no network/DB — mirrors test_signals_ingest_drain.py's style.
"""

import logging
from unittest.mock import patch

import httpx
import pytest

from clear_pipeline.providers import idmc
from clear_pipeline.providers.idmc import (
    KEEP,
    RETRACT,
    _SIGNAL_DATE_KEYS,
    _content_hash,
    _parse_coordinate,
    _parse_event,
    build_idmc_signal_input,
    build_signal_content_update,
    fetch_idu_records,
    group_member,
    resolve_group,
)


_LLM_DATES = {
    "startDate": "2026-01-03",
    "startDateAccuracy": "MONTH",
    "endDate": "2026-01-04",
    "endDateAccuracy": "WEEK",
}


def _raw(**overrides) -> dict:
    row = {
        "id": 1,
        "figure": 100,
        "iso3": "SDN",
        "displacement_type": "Conflict",
        "role": "Recommended figure",
        "event_name": "Clashes in Darfur",
        "standard_popup_text": "Some description",
        "latitude": 13.578933333333332,
        "longitude": 24.743561,
        "locations_name": "Al Fasher, North Darfur State, Sudan",
        "locations_type": "Origin",
        "locations_coordinates": "13.30913, 25.517651",
        "locations_accuracy": "Locality",
        "displacement_start_date": "2026-01-01",
        "displacement_end_date": "2026-01-05",
        "source_url": "https://example.com",
        "created_at": "2026-01-06T00:00:00Z",
    }
    row.update(overrides)
    return row


def _parsed(**raw_overrides) -> dict:
    """A record as `build_idmc_signal_input` actually receives it in
    production: the output of `_parse_event` with `content_hash` attached,
    exactly like `fetch_idu_records` does before handing a record to a
    connector."""
    result = _parse_event(_raw(**raw_overrides))
    assert result is not None
    result["content_hash"] = _content_hash(result["raw"])
    return result


# Real (id-altered) IDU row with 3 named locations — used to confirm a
# multi-location row resolves to a single signal anchored on the row's own
# centroid, ignoring locations_coordinates.
def _multi_location_raw() -> dict:
    return _raw(
        id=900001,
        figure=1750,
        locations_name=(
            "Al Fasher, North Darfur State, Sudan; "
            "Kabkabiya, North Darfur State, Sudan; "
            "Tawilah, Al Fasher, North Darfur State, Sudan"
        ),
        locations_type="Origin and destination; Destination; Destination",
        locations_coordinates="13.30913, 25.517651; 13.9138, 23.851801; 13.51387, 24.861231",
        locations_accuracy="Locality; Locality; Locality",
    )


def _parsed_from(raw: dict) -> dict:
    result = _parse_event(raw)
    assert result is not None
    result["content_hash"] = _content_hash(result["raw"])
    return result


# ── _parse_event: edge cases ──────────────────────────────────────────────


def test_missing_id_returns_none():
    assert _parse_event(_raw(id=None)) is None


def test_missing_figure_returns_none():
    assert _parse_event(_raw(figure=None)) is None


def test_malformed_figure_returns_none():
    assert _parse_event(_raw(figure="not-a-number")) is None


def test_description_html_is_cleaned():
    text = (
        "<b> Sudan:               76 displacements, 01 July      - 30 July      </b>"
        " <br> A total of 76 people were displaced. <BR/> IOM DTM - 24 September 2026"
    )
    result = _parse_event(_raw(standard_popup_text=text))
    assert result["description"] == (
        "Sudan: 76 displacements, 01 July - 30 July\n"
        "A total of 76 people were displaced.\n"
        "IOM DTM - 24 September 2026"
    )


def test_malformed_latitude_discards_valid_longitude_too():
    """The lat/lng parse is one shared try/except — a bad latitude raises
    before the longitude line ever runs, so a perfectly good longitude is
    silently discarded along with it. Locking in current behavior."""
    result = _parse_event(_raw(latitude="not-a-float", longitude=24.5))
    assert result is not None
    assert result["lat"] is None
    assert result["lng"] is None


# ── group_member / resolve_group: event_id/role supersession ───────────────
# Group primitives for `<source>_reconcile`, which assembles each group from
# batch and gold, so competing rows get the same verdict in one poll or a week
# apart. `resolve_group` takes one group and is total, so a reversal is detectable.


def _member(external_id: str, **overrides) -> dict:
    member = group_member(external_id, _raw(**overrides))
    assert member is not None
    return member


def test_recommended_figure_retracts_triangulation_in_same_group():
    recommended = _member("1", event_id="ev-1", role="Recommended figure")
    triangulation = _member("2", event_id="ev-1", role="Triangulation")

    assert resolve_group([recommended, triangulation]) == {"1": KEEP, "2": RETRACT}


def test_one_place_triangulation_group_keeps_only_most_recent():
    older = _member("1", event_id="ev-1", role="Triangulation", created_at="2026-01-01T00:00:00Z")
    newer = _member("2", event_id="ev-1", role="Triangulation", created_at="2026-01-05T00:00:00Z")

    assert resolve_group([older, newer]) == {"1": RETRACT, "2": KEEP}


def test_triangulation_figures_of_two_places_are_both_kept():
    place_a_old = _member("1", event_id="ev-1", role="Triangulation", created_at="2026-11-01T00:00:00Z")
    place_b = _member(
        "2",
        event_id="ev-1",
        role="Triangulation",
        created_at="2026-11-02T00:00:00Z",
        locations_coordinates="13.5, 24.8",
    )
    place_a_new = _member("3", event_id="ev-1", role="Triangulation", created_at="2026-11-05T00:00:00Z")

    assert resolve_group([place_a_old, place_b, place_a_new]) == {"1": RETRACT, "2": KEEP, "3": KEEP}


def test_an_empty_role_counts_as_triangulation():
    triangulation = _member("1", event_id="ev-1", role="Triangulation", created_at="2026-01-01T00:00:00Z")
    empty = _member("2", event_id="ev-1", role=None, created_at="2026-01-05T00:00:00Z")

    assert resolve_group([triangulation, empty]) == {"1": RETRACT, "2": KEEP}


def test_a_role_other_than_recommended_counts_as_triangulation():
    triangulation = _member("1", event_id="ev-1", role="Triangulation", created_at="2026-01-01T00:00:00Z")
    other = _member("2", event_id="ev-1", role="Some other role", created_at="2026-01-05T00:00:00Z")

    assert resolve_group([triangulation, other]) == {"1": RETRACT, "2": KEEP}


def test_row_with_no_event_id_is_not_a_group_member():
    """No event_id: a group of one, which `_reconcile` leaves alone."""
    assert group_member("1", _raw(event_id=None)) is None
    assert group_member("1", None) is None


def test_group_member_reads_the_same_fields_from_a_raw_row():
    """`rawData` holds the raw IDU row, so polled and gold rows normalize
    identically: the basis of any cross-poll verdict."""
    raw = _raw(event_id=7, role="Triangulation", created_at="2026-01-06T00:00:00Z")
    member = group_member("42", raw)
    assert member == {
        "externalId": "42",
        "groupKey": "idmc:eventId:7",  # namespaced — see group_key's docstring
        "role": "Triangulation",
        "createdAt": "2026-01-06T00:00:00Z",
        "place": (raw["locations_coordinates"], raw["locations_type"]),
    }


def test_group_member_normalizes_a_null_role():
    """IDU can send a null role; the rules compare against exact strings, so
    it has to land as "" rather than None (same `or ""` _parse_event uses)."""
    assert _member("1", event_id="ev-1", role=None)["role"] == ""


def test_resolve_group_is_total_so_a_reversal_is_detectable():
    """Every member gets a verdict, keepers included, so a caller can spot a
    retracted row coming back to life."""
    members = [
        _member("1", event_id="ev-1", role="Recommended figure"),
        _member("2", event_id="ev-1", role="Triangulation"),
        _member("3", event_id="ev-1", role="Some other role"),
    ]
    assert set(resolve_group(members)) == {"1", "2", "3"}


# ── _content_hash / _round_centroid: coordinate-noise rounding ────────────
# IDMC's backend recomputes latitude/longitude/centroid independently on
# every poll with float noise around 1e-11 to 1e-14 degrees — these tests
# guard the fingerprint against flagging that noise as a real revision.


def test_content_hash_ignores_latitude_longitude_float_noise():
    raw_a = _raw(latitude=13.578933333333332, longitude=24.743561)
    raw_b = _raw(latitude=13.578933333333335, longitude=24.743561000001)
    assert _content_hash(raw_a) == _content_hash(raw_b)


def test_content_hash_treats_int_and_float_coordinate_as_equal():
    raw_a = _raw(latitude=9, longitude=24.743561)
    raw_b = _raw(latitude=9.0, longitude=24.743561)
    assert _content_hash(raw_a) == _content_hash(raw_b)


def test_content_hash_ignores_centroid_noise():
    raw_a = _raw(centroid="[13.578933333333332, 24.743561]")
    raw_b = _raw(centroid="[13.5789333333349, 24.7435612222]")
    assert _content_hash(raw_a) == _content_hash(raw_b)


def test_content_hash_changes_on_real_content_change():
    raw_a = _raw(figure=100)
    raw_b = _raw(figure=200)
    assert _content_hash(raw_a) != _content_hash(raw_b)


# ── _parse_coordinate ─────────────────────────────────────────────────────


def test_parse_coordinate_valid_pair():
    assert _parse_coordinate("13.30913, 25.517651") == (13.30913, 25.517651)


def test_parse_coordinate_malformed_returns_none():
    assert _parse_coordinate("not a coordinate") is None


def test_parse_coordinate_empty_returns_none():
    assert _parse_coordinate("") is None


# ── build_idmc_signal_input: location resolution ──────────────────────────
# enrich_with_geoparser is mocked to a no-op throughout — it makes a real
# Nominatim network call otherwise.


def test_single_location_row_uses_row_centroid_for_lat_lng():
    parsed = _parsed()
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser"):
        input_data = build_idmc_signal_input(parsed, source_id="src-1")

    assert input_data["lat"] == 13.578933333333332
    assert input_data["lng"] == 24.743561
    assert "originId" not in input_data
    assert "destinationId" not in input_data
    assert "locationId" not in input_data


def test_multi_location_row_uses_row_centroid_ignoring_per_location_coordinates():
    """The signal's lat/lng always comes from the row's own centroid
    (latitude/longitude), regardless of how many locations the row's
    locations_coordinates field lists individually."""
    parsed = _parsed_from(_multi_location_raw())
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser"):
        input_data = build_idmc_signal_input(parsed, source_id="src-1")

    assert input_data["lat"] == 13.578933333333332
    assert input_data["lng"] == 24.743561
    assert "originId" not in input_data
    assert "destinationId" not in input_data


def test_sets_url_from_source_url():
    parsed = _parsed(source_url="https://example.com/174447")
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser"):
        input_data = build_idmc_signal_input(parsed, source_id="src-1")

    assert input_data["url"] == "https://example.com/174447"


def test_carries_title_description_severity_content_hash():
    parsed = _parsed(event_name="Clashes in Darfur", figure=15_000)
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser"):
        input_data = build_idmc_signal_input(parsed, source_id="src-1")

    assert input_data["externalId"] == "idmc:1"
    assert input_data["title"] == "Clashes in Darfur"
    assert input_data["description"] == "Some description"
    assert input_data["severity"] == 4  # figure >= 10_000
    assert input_data["contentHash"] == parsed["content_hash"]


def test_partial_coordinate_skips_lat_lng_and_logs_warning(caplog):
    parsed = _parsed(longitude=None)
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser"), \
         caplog.at_level(logging.WARNING):
        input_data = build_idmc_signal_input(parsed, source_id="src-1")

    assert "lat" not in input_data
    assert "lng" not in input_data
    assert "partial coordinate" in caplog.text


def test_missing_both_coordinates_skips_lat_lng_without_warning(caplog):
    parsed = _parsed(latitude=None, longitude=None)
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser"), \
         caplog.at_level(logging.WARNING):
        input_data = build_idmc_signal_input(parsed, source_id="src-1")

    assert "lat" not in input_data
    assert "lng" not in input_data
    assert "partial coordinate" not in caplog.text


def test_calls_enrich_with_geoparser():
    parsed = _parsed()
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser") as mock_geoparse:
        build_idmc_signal_input(parsed, source_id="src-1")

    mock_geoparse.assert_called_once()


def test_promote_defaults_true_and_threads_through_to_geoparser():
    parsed = _parsed()
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser") as mock_geoparse:
        build_idmc_signal_input(parsed, source_id="src-1")
    assert mock_geoparse.call_args.kwargs["promote"] is True

    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser") as mock_geoparse:
        build_idmc_signal_input(parsed, source_id="src-1", promote=False)
    assert mock_geoparse.call_args.kwargs["promote"] is False


# ── build_signal_content_update ──────────────────────────────────────────


def _create_input(**over) -> dict:
    data = {
        "sourceId": "src-1",
        "externalId": "idmc:174447",
        "rawData": {"figure": 1500},
        "publishedAt": "2026-01-06T00:00:00Z",
        "title": "Clashes in Darfur",
        "description": "Some description",
        "severity": 3,
        "contentHash": "hash123",
    }
    data.update(over)
    return data


def test_build_signal_content_update_is_keyed_by_natural_key():
    update_input = build_signal_content_update(_create_input())
    assert update_input["sourceId"] == "src-1"
    assert update_input["externalId"] == "idmc:174447"
    assert "id" not in update_input
    assert update_input["contentHash"] == "hash123"
    assert update_input["rawData"] == {"figure": 1500}
    assert update_input["title"] == "Clashes in Darfur"
    assert update_input["description"] == "Some description"
    assert update_input["severity"] == 3


def test_build_signal_content_update_takes_no_signal_id():
    import inspect

    params = inspect.signature(build_signal_content_update).parameters
    assert list(params) == ["input_data", "retracted"]
    assert params["retracted"].kind is inspect.Parameter.KEYWORD_ONLY


def test_build_signal_content_update_retracted_absent_true_false():
    assert "retracted" not in build_signal_content_update(_create_input())
    assert build_signal_content_update(_create_input(), retracted=True)["retracted"] is True
    assert build_signal_content_update(_create_input(), retracted=False)["retracted"] is False


def test_build_signal_content_update_passes_raw_s3_key_through_never_as_none():
    key = "raw/idmc/2026-01-06/174447.json"
    assert build_signal_content_update(_create_input(rawS3Key=key))["rawS3Key"] == key
    assert "rawS3Key" not in build_signal_content_update(_create_input())
    assert "rawS3Key" not in build_signal_content_update(_create_input(rawS3Key=None))


def test_content_hash_ignores_raw_s3_key():
    """The hash is over the raw IDU row; rawS3Key is added after, on the
    signal input, and never reaches it."""
    parsed = _parsed()
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser"):
        signal_input = build_idmc_signal_input(parsed, source_id="src-1")
    signal_input["rawS3Key"] = "raw/idmc/2026-01-06/1.json"
    assert signal_input["contentHash"] == _content_hash(parsed["raw"])


def test_build_signal_content_update_omits_absent_optional_fields():
    """lat/lng/geoparsedData stay absent when not in input_data — an absent
    key leaves that column alone, sending None would null it out. url (like
    title/description/severity) always syncs to the latest value instead, so
    it appears even when absent from input_data."""
    update_input = build_signal_content_update(_create_input(description=None))
    assert update_input["url"] is None
    for absent_field in ("lat", "lng", "geoparsedData"):
        assert absent_field not in update_input


def test_build_signal_content_update_carries_present_optional_fields():
    update_input = build_signal_content_update(_create_input(
        url="https://example.com", lat=13.6, lng=24.7, geoparsedData={"candidate": "Nyala"},
    ))
    assert update_input["url"] == "https://example.com"
    assert update_input["lat"] == 13.6
    assert update_input["lng"] == 24.7
    assert update_input["geoparsedData"] == {"candidate": "Nyala"}


def test_build_signal_content_update_never_includes_location_id():
    """locationId isn't produced by build_idmc_signal_input at all — it's
    resolved server-side from lat/lng — so it should never appear here."""
    assert "locationId" not in build_signal_content_update(_create_input())


# ── fetch_idu_records: no cross-poll dedup ───────────────────────────────


class _NoRedis:
    """Any Redis call from the fetch path is a failure."""

    def __getattr__(self, name):
        raise AssertionError(f"fetch_idu_records touched Redis: {name}")


def test_fetch_idu_records_returns_every_row_on_each_poll_without_redis():
    rows = [_raw(id=1), _raw(id=2, figure=250)]
    with patch.object(idmc, "_fetch_all", return_value=rows), \
         patch.object(idmc, "_redis", _NoRedis()):
        first = fetch_idu_records()
        second = fetch_idu_records()
    assert [r["idu_id"] for r in first] == ["1", "2"]
    assert [r["idu_id"] for r in second] == ["1", "2"]


def test_fetch_idu_records_returns_in_batch_duplicate_once():
    rows = [_raw(id=1), _raw(id=1)]
    with patch.object(idmc, "_fetch_all", return_value=rows), \
         patch.object(idmc, "_redis", _NoRedis()):
        assert len(fetch_idu_records()) == 1


def test_fetch_idu_records_keeps_a_revised_row_with_a_new_hash():
    rows = [_raw(id=1, figure=100), _raw(id=1, figure=900)]
    with patch.object(idmc, "_fetch_all", return_value=rows), \
         patch.object(idmc, "_redis", _NoRedis()):
        out = fetch_idu_records()
    assert len(out) == 2
    assert out[0]["content_hash"] != out[1]["content_hash"]


def test_fetch_idu_records_still_computes_content_hash():
    with patch.object(idmc, "_fetch_all", return_value=[_raw(id=1)]), \
         patch.object(idmc, "_redis", _NoRedis()):
        (rec,) = fetch_idu_records()
    assert rec["content_hash"] == _content_hash(rec["raw"])


def test_mark_seen_is_removed():
    assert not hasattr(idmc, "mark_seen")


def test_fetch_all_refuses_an_unset_client_id_before_any_request():
    with patch.object(idmc.settings, "idmc_client_id", ""), \
         patch.object(idmc.httpx, "get", side_effect=AssertionError("request sent")), \
         pytest.raises(RuntimeError, match="IDMC_CLIENT_ID"):
        idmc._fetch_all()


def test_fetch_all_logs_a_failed_request_without_the_client_id(caplog):
    request = httpx.Request("GET", idmc.IDU_URL, params={"client_id": "s3cret"})
    with patch.object(idmc.settings, "idmc_client_id", "s3cret"), \
         patch.object(idmc.httpx, "get", return_value=httpx.Response(403, request=request)), \
         caplog.at_level(logging.ERROR, logger=idmc.logger.name):
        assert idmc._fetch_all() == []
    assert "HTTP 403" in caplog.text
    assert "s3cret" not in caplog.text


def _build(**raw_overrides) -> dict:
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser"):
        return build_idmc_signal_input(_parsed(**raw_overrides), source_id="src-1")


def _build_with_llm_dates(llm_dates: dict, **raw_overrides) -> dict:
    with patch("clear_pipeline.providers.idmc.enrich_with_geoparser"), \
         patch("clear_pipeline.providers.idmc.extract_event", return_value=object()), \
         patch("clear_pipeline.providers.idmc.extracted_signal_fields", return_value=dict(llm_dates)):
        return build_idmc_signal_input(_parsed(**raw_overrides), source_id="src-1")


def test_signal_dates_are_the_displacement_dates():
    input_data = _build()
    assert input_data["startDate"] == "2026-01-01"
    assert input_data["startDateAccuracy"] == "DAY"
    assert input_data["endDate"] == "2026-01-05"
    assert input_data["endDateAccuracy"] == "DAY"
    assert input_data["publishedAt"] == "2026-01-06T00:00:00Z"


def test_displacement_dates_replace_the_llm_dates():
    input_data = _build_with_llm_dates(_LLM_DATES)
    assert input_data["startDate"] == "2026-01-01"
    assert input_data["startDateAccuracy"] == "DAY"
    assert input_data["endDate"] == "2026-01-05"
    assert input_data["endDateAccuracy"] == "DAY"


def test_llm_end_date_is_dropped_when_the_displacement_end_date_is_unusable():
    input_data = _build_with_llm_dates(_LLM_DATES, displacement_end_date=None)
    assert input_data["startDate"] == "2026-01-01"
    assert input_data["endDate"] is None
    assert input_data["endDateAccuracy"] is None


@pytest.mark.parametrize("start", [None, "", "2026-01", "2026-13-01", "soon", 20260101])
def test_llm_dates_stay_when_the_displacement_start_date_is_unusable(start):
    input_data = _build_with_llm_dates(_LLM_DATES, displacement_start_date=start)
    for key, value in _LLM_DATES.items():
        assert input_data[key] == value


@pytest.mark.parametrize("start", [None, "", "2026-01", "soon"])
def test_no_signal_dates_without_a_displacement_start_date_or_llm_dates(start):
    input_data = _build(displacement_start_date=start)
    for key in _SIGNAL_DATE_KEYS:
        assert key not in input_data


@pytest.mark.parametrize("end", [None, "", "2025-12-31", "2026-01", "later"])
def test_end_date_is_null_when_missing_malformed_or_before_the_start(end):
    input_data = _build(displacement_end_date=end)
    assert input_data["startDate"] == "2026-01-01"
    assert input_data["endDate"] is None
    assert input_data["endDateAccuracy"] is None


def test_one_day_displacement_has_the_same_start_and_end():
    input_data = _build(displacement_end_date="2026-01-01")
    assert input_data["startDate"] == input_data["endDate"] == "2026-01-01"


def test_displacement_start_date_more_than_180_days_before_publication_is_kept():
    input_data = _build(displacement_start_date="2025-06-01", created_at="2026-01-06T00:00:00Z")
    assert input_data["startDate"] == "2025-06-01"


def test_content_update_carries_the_displacement_dates():
    update = build_signal_content_update(_build())
    assert update["startDate"] == "2026-01-01"
    assert update["startDateAccuracy"] == "DAY"
    assert update["endDate"] == "2026-01-05"
    assert update["endDateAccuracy"] == "DAY"


def test_content_update_clears_a_stored_end_date_when_the_displacement_end_date_is_unusable():
    update = build_signal_content_update(_build_with_llm_dates(_LLM_DATES, displacement_end_date="later"))
    assert update["startDate"] == "2026-01-01"
    assert update["endDate"] is None
    assert update["endDateAccuracy"] is None
