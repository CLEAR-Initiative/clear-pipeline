"""`iceberg_catalog` table helpers: schema evolution and the empty-overwrite guard."""

from unittest.mock import patch

import pytest
from pyiceberg.exceptions import NoSuchTableError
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


def test_existing_table_writes_no_new_metadata_file(tmp_path):
    iceberg_catalog.ensure_table("silver", "t", _V1)
    iceberg_catalog.ensure_table("silver", "t", _V1)
    assert len(list((tmp_path / "wh").rglob("*.metadata.json"))) == 1


def test_table_another_run_creates_meanwhile_is_loaded():
    iceberg_catalog.ensure_table("silver", "t", _V1)
    cat = iceberg_catalog.catalog()
    existing = cat.load_table("silver.t")
    with (
        patch.object(iceberg_catalog, "catalog", return_value=cat),
        patch.object(cat, "load_table", side_effect=[NoSuchTableError("silver.t"), existing]),
    ):
        assert iceberg_catalog.ensure_table("silver", "t", _V1).metadata_location == existing.metadata_location


def test_zero_rows_never_empty_a_filled_table():
    table = iceberg_catalog.ensure_table("silver", "t", _V1)
    iceberg_catalog.overwrite(table, [{"a": "x"}])
    with pytest.raises(ValueError, match="0 rows"):
        iceberg_catalog.overwrite(table, [])
    assert _load("silver.t").scan().to_arrow().num_rows == 1


def test_zero_rows_into_an_empty_table_is_fine():
    iceberg_catalog.overwrite(iceberg_catalog.ensure_table("silver", "t", _V1), [])
