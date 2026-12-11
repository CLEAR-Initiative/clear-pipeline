import io
import json
from datetime import UTC, date, datetime, timedelta
from unittest.mock import patch

import dagster as dg
import pytest

from clear_pipeline.defs.displacement_flows.idmc import silver
from clear_pipeline.defs.gx_pipeline.signal_ids import signal_id
from clear_pipeline.defs.iceberg_catalog import catalog
from clear_pipeline.signals.config import settings


STORED = datetime(2026, 10, 6, tzinfo=UTC)


class _FakeS3:
    def __init__(self, objects: dict[str, dict]):
        self.objects = {k: json.dumps(v).encode() for k, v in objects.items()}

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[Key])}

    def get_paginator(self, _op):
        # Stored one minute apart, in the order given.
        stored = {k: STORED + timedelta(minutes=i) for i, k in enumerate(self.objects)}

        class _P:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k, "LastModified": t} for k, t in stored.items() if k.startswith(Prefix)]}

        return _P()


def _record(idu_id: str = "900001", content_hash: str = "h1", **raw) -> dict:
    """A stored IDU revision as gx writes it, with made-up values."""
    return {
        "idu_id": idu_id, "content_hash": content_hash, "description": "Sudan: 120 displacements",
        "raw": {
            "id": int(idu_id), "figure": 120, "qualifier": "more than or equal to", "role": "Triangulation",
            "displacement_start_date": "2026-10-01", "displacement_end_date": "2026-10-03",
            "created_at": "2026-10-05T08:00:00Z", "country": "Sudan", "iso3": "SDN", "event_id": 81000,
            "locations_type": "Origin; Destination; Destination",
            "locations_name": "Bara, Sudan; El Obeid, Sudan; Kosti, Sudan",
            "locations_coordinates": "13.7, 30.4; 13.2, 30.2; 13.2, 32.7",
            "locations_accuracy": "Point; District/Zone/Department (ADM2); District/Zone/Department (ADM2)",
            **raw,
        },
    }


def test_an_idu_revision_becomes_one_flow_named_after_its_idu_id():
    row = silver.convert_idu_record_to_silver_row(_record())

    assert (row["flow_id"], row["signal_id"]) == ("idmc:900001", signal_id("idmc:900001"))
    assert (row["value"], row["value_people"], row["unit_type"], row["value_qualifier"]) == (120, 120, "people", "at_least")
    assert (row["start_date"], row["end_date"], row["recording_date"]) == (date(2026, 10, 1), date(2026, 10, 3), date(2026, 10, 5))
    assert (row["extractor_version"], row["signal_series"]) == ("h1", "81000")
    assert "role" not in row


def test_an_idu_rows_places_pair_each_name_with_its_coordinates_and_accuracy():
    row = silver.convert_idu_record_to_silver_row(_record())

    assert row["origin_locations"] == [{
        "location_name_raw": "Bara, Sudan", "country_iso3": "SDN", "location_accuracy": "Exact", "lat": 13.7, "lon": 30.4,
    }]
    assert [(p["location_name_raw"], p["location_accuracy"], p["lon"]) for p in row["destination_locations"]] == [
        ("El Obeid, Sudan", "Admin2", 30.2), ("Kosti, Sudan", "Admin2", 32.7),
    ]


def test_a_place_that_is_origin_and_destination_is_in_both_lists():
    # The real (id-altered) IDU row in test_idmc.py.
    raw = _record(
        locations_type="Origin and destination; Destination; Destination",
        locations_name="Al Fasher, North Darfur State, Sudan; Kabkabiya, North Darfur State, Sudan; "
                       "Tawilah, Al Fasher, North Darfur State, Sudan",
        locations_coordinates="13.30913, 25.517651; 13.9138, 23.851801; 13.51387, 24.861231",
        locations_accuracy="Locality; Locality; Locality",
    )["raw"]

    lists = silver.places(raw)

    assert [p["location_name_raw"] for p in lists["origin_locations"]] == ["Al Fasher, North Darfur State, Sudan"]
    assert [(p["location_name_raw"].split(",")[0], p["location_accuracy"]) for p in lists["destination_locations"]] == [
        ("Al Fasher", "Admin3"), ("Kabkabiya", "Admin3"), ("Tawilah", "Admin3"),
    ]


def test_places_with_more_names_than_coordinates_fail():
    with pytest.raises(ValueError):
        silver.places(_record(locations_coordinates="13.7, 30.4")["raw"])


def _stored(*records: dict) -> list[tuple[datetime, dict]]:
    """`records` as stored one minute apart, in the order given."""
    return [(STORED + timedelta(minutes=i), r) for i, r in enumerate(records)]


def test_an_events_recommended_figures_are_its_latest():
    stored = _stored(
        _record("1", "h1", role="Recommended figure"),
        _record("2", "h2", role="Triangulation", created_at="2026-10-09T08:00:00Z"),
    )

    assert silver.latest_revisions(stored) == {("1", "h1")}


def test_an_idu_counts_by_its_last_stored_revision():
    stored = _stored(
        _record("1", "h1", role="Recommended figure"),
        _record("2", "h2", role="Triangulation", locations_coordinates="1.0, 1.0; 2.0, 2.0; 3.0, 3.0"),
        _record("1", "h3", role="Triangulation"),
    )

    assert silver.latest_revisions(stored) == {("1", "h3"), ("2", "h2")}


def test_without_a_recommended_figure_the_latest_idu_of_each_place_pair_is_latest():
    stored = _stored(
        _record("1", "h1", created_at="2026-10-05T08:00:00Z"),
        _record("2", "h2", created_at="2026-10-07T08:00:00Z"),
        _record("3", "h3", created_at="2026-10-06T08:00:00Z", locations_type="Origin; Destination; Origin"),
    )

    assert silver.latest_revisions(stored) == {("2", "h2"), ("3", "h3")}


def test_revisions_stored_at_the_same_time_resolve_alike_in_any_listing_order():
    a, b = _record(content_hash="h1"), _record(content_hash="h2")

    latest = silver.latest_revisions([(STORED, a), (STORED, b)])

    assert len(latest) == 1
    assert silver.latest_revisions([(STORED, b), (STORED, a)]) == latest


def test_an_idu_without_an_event_counts_on_its_own():
    assert silver.latest_revisions(_stored(_record("1", "h1", event_id=None))) == {("1", "h1")}


def test_silver_keeps_each_revision_once_even_when_stored_twice(tmp_path):
    s3 = _FakeS3({
        "raw/idmc/2026-10-05/900001.json": _record(content_hash="h1"),
        "raw/idmc/2026-10-05/900001/h1.json": _record(content_hash="h1"),
        "raw/idmc/2026-10-05/900001/h2.json": _record(content_hash="h2", figure=150),
    })
    with (
        patch("clear_pipeline.defs.signals.lake.s3_client", return_value=s3),
        patch.object(settings, "s3_bucket", "b"),
        patch.object(settings, "iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch.object(settings, "iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
    ):
        assert dg.materialize([silver.idmc_displacement_flows_silver]).success
        rows = catalog().load_table("silver.idmc_displacement_flows").scan().to_arrow().to_pylist()

    assert sorted((r["extractor_version"], r["value"], r["is_latest"]) for r in rows) == [("h1", 120, False), ("h2", 150, True)]


def test_silver_skips_the_revisions_gx_quarantined(tmp_path):
    s3 = _FakeS3({
        "raw/idmc/2026-10-05/900001/h1.json": _record(content_hash="h1", event_id=None),
        "quarantine/idmc/2026-10-05/900001/h1.json": _record(content_hash="h1", event_id=None),
        "raw/idmc/2026-10-05/900001/h2.json": _record(content_hash="h2"),
    })
    with patch.object(settings, "s3_bucket", "b"):
        stored = silver.stored_revisions(s3)

    assert [r["content_hash"] for _, r in stored] == ["h2"]
