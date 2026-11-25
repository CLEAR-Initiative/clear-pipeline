"""`iceberg_catalog` table helpers: schema evolution."""

from unittest.mock import patch

import pytest
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType

from clear_pipeline.defs import iceberg_catalog

_V1 = Schema(NestedField(1, "a", StringType(), required=False))
_V2 = Schema(NestedField(1, "a", StringType(), required=False), NestedField(2, "b", StringType(), required=False))


@pytest.fixture(autouse=True)
def _local_catalog(tmp_path):
    s = iceberg_catalog.settings
    with (
        patch.object(s, "iceberg_warehouse", f"file://{tmp_path / 'wh'}"),
        patch.object(s, "iceberg_catalog_uri", f"sqlite:///{tmp_path / 'cat.db'}"),
    ):
        yield


def _load(identifier: str):
    return iceberg_catalog.catalog().load_table(identifier)


def test_new_column_in_code_is_added_to_existing_table():
    iceberg_catalog.ensure_table("silver", "t", _V1)
    iceberg_catalog.ensure_table("silver", "t", _V2)
    assert _load("silver.t").schema().column_names == ["a", "b"]


def test_unchanged_schema_makes_no_commit():
    before = iceberg_catalog.ensure_table("silver", "t", _V1).metadata_location
    assert iceberg_catalog.ensure_table("silver", "t", _V1).metadata_location == before
