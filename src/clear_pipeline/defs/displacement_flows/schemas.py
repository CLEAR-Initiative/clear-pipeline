"""Iceberg schemas of the displacement flows tables."""

from enum import StrEnum

from pyiceberg.schema import Schema
from pyiceberg.types import (
    BooleanType, DateType, DoubleType, ListType, LongType, NestedField, StringType, StructType, TimestamptzType,
)

# Always true once gold has filtered on is_latest, so only silver keeps them.
SELECTION_FIELDS = frozenset({"uses_latest_extractor", "is_latest"})
# The evidence behind each figure: gold keeps it for analysts, push sends clear-api only the flows.
EXTRACTION_FIELDS = frozenset({
    "extractor_version", "signal_series", "relevant_text", "derivation", "created_at", "updated_at",
})


class LocationList(StrEnum):
    """The two place-list columns of a flow row."""
    ORIGIN = "origin_locations"
    DESTINATION = "destination_locations"


SCHEMA = Schema(
    NestedField(1, "flow_id", StringType(), required=False),
    NestedField(2, "parent_flow_id", StringType(), required=False),
    NestedField(3, "value", LongType(), required=False),
    NestedField(4, "unit_type", StringType(), required=False),
    NestedField(5, "value_qualifier", StringType(), required=False),
    NestedField(6, "start_date", DateType(), required=False),
    NestedField(7, "start_date_accuracy", StringType(), required=False),
    NestedField(8, "end_date", DateType(), required=False),
    NestedField(9, "end_date_accuracy", StringType(), required=False),
    # Each holds its places, e.g. [{"location_name_raw": "Kadugli", "country_iso3": "SDN", "location_accuracy": "Admin3",
    # "lat": 10.876, "lon": 30.07514}, ...]; location_accuracy is Country, Admin1, Admin2, Admin3, Site, Exact or Unknown.
    NestedField(10, LocationList.ORIGIN, ListType(11, StructType(
        NestedField(12, "location_name_raw", StringType(), required=False),
        NestedField(44, "country_iso3", StringType(), required=False),
        NestedField(45, "location_accuracy", StringType(), required=False),
        NestedField(46, "lat", DoubleType(), required=False),
        NestedField(52, "lon", DoubleType(), required=False),
    ), element_required=False), required=False),
    NestedField(13, LocationList.DESTINATION, ListType(14, StructType(
        NestedField(15, "location_name_raw", StringType(), required=False),
        NestedField(47, "country_iso3", StringType(), required=False),
        NestedField(48, "location_accuracy", StringType(), required=False),
        NestedField(49, "lat", DoubleType(), required=False),
        NestedField(53, "lon", DoubleType(), required=False),
    ), element_required=False), required=False),
    NestedField(16, "uses_latest_extractor", BooleanType(), required=False),
    NestedField(17, "signal_id", StringType(), required=False),
    NestedField(18, "relevant_text", StringType(), required=False),
    NestedField(19, "source_provider", StringType(), required=False),
    NestedField(20, "recording_date", DateType(), required=False),
    NestedField(21, "extractor_version", StringType(), required=False),
    NestedField(22, "measure_kind", StringType(), required=False),
    NestedField(23, "movement_type", StringType(), required=False),
    NestedField(24, "population_type", StringType(), required=False),
    NestedField(25, "report_id", StringType(), required=False),
    NestedField(26, "household_size", DoubleType(), required=False),
    NestedField(27, "gender", StringType(), required=False),
    NestedField(28, "age_group", StringType(), required=False),
    NestedField(29, "aggregation_level", StringType(), required=False),
    NestedField(32, "displacement_scope", StringType(), required=False),
    NestedField(33, "created_at", TimestamptzType(), required=False),
    NestedField(34, "updated_at", TimestamptzType(), required=False),
    NestedField(35, "value_people", LongType(), required=False),
    NestedField(36, "country_raw", StringType(), required=False),
    # Set only on a row computed from a percentage of its parent row.
    NestedField(37, "derivation", StructType(
        NestedField(38, "percentage", DoubleType(), required=False),
        NestedField(39, "base_figure", LongType(), required=False),
        NestedField(40, "base_unit", StringType(), required=False),
        NestedField(41, "base_quote", StringType(), required=False),
        NestedField(42, "rounding", StringType(), required=False),
    ), required=False),
    NestedField(43, "signal_series", StringType(), required=False),
    # The rows gold keeps; each source's silver sets it by that source's own rule.
    NestedField(51, "is_latest", BooleanType(), required=False),
)
GOLD_SCHEMA = Schema(*(f for f in SCHEMA.fields if f.name not in SELECTION_FIELDS))
FLOWS_PUSH_SCHEMA = Schema(*(f for f in GOLD_SCHEMA.fields if f.name not in {*LocationList, *EXTRACTION_FIELDS}))
FLOW_LOCATIONS_PUSH_SCHEMA = Schema(
    NestedField(1, "flow_id", StringType(), required=False),
    NestedField(2, "role", StringType(), required=False),
    NestedField(3, "location_name_raw", StringType(), required=False),
    NestedField(4, "country_iso3", StringType(), required=False),
    NestedField(5, "location_accuracy", StringType(), required=False),
    NestedField(6, "lat", DoubleType(), required=False),
    NestedField(7, "lon", DoubleType(), required=False),
)
