import json

import pandas as pd
from pyiceberg.expressions import In, StartsWith
from pyiceberg.expressions.literals import literal
from pyiceberg.schema import Schema
from pyiceberg.types import BooleanType, DoubleType, LongType, NestedField, StringType

from clear_pipeline.defs.gx_pipeline.signal_ids import signal_id
from clear_pipeline.defs.iceberg_catalog import ensure_table, snapshot_predates_schema

NAMESPACE = "gold"

_COLUMNS = [
    "externalId", "eventId", "relevanceScore", "eventType", "districtKey",
    "matchOutcome", "severity", "populationAffectedContribution",
    "casualtiesContribution", "createdAt", "pushedAt", "signalInputJson",
    "groupKey", "retracted", "pushedState", "signalId", "routeOccurrence",
    "glideCode", "routeAnalysis",
]

_SCHEMA = Schema(
    NestedField(1, "externalId", StringType(), required=True),
    NestedField(2, "eventId", StringType(), required=False),
    NestedField(3, "relevanceScore", DoubleType(), required=False),
    NestedField(4, "eventType", StringType(), required=False),
    NestedField(5, "districtKey", StringType(), required=False),
    NestedField(6, "matchOutcome", StringType(), required=False),
    NestedField(7, "severity", LongType(), required=False),
    NestedField(8, "populationAffectedContribution", LongType(), required=False),
    NestedField(9, "casualtiesContribution", LongType(), required=False),
    NestedField(10, "createdAt", StringType(), required=False),
    NestedField(11, "pushedAt", StringType(), required=False),
    NestedField(12, "signalInputJson", StringType(), required=False),
    NestedField(13, "groupKey", StringType(), required=False),
    NestedField(14, "retracted", BooleanType(), required=False),
    NestedField(15, "pushedState", StringType(), required=False),
    NestedField(16, "signalId", StringType(), required=False),
    NestedField(17, "routeOccurrence", BooleanType(), required=False),
    NestedField(18, "glideCode", StringType(), required=False),
    NestedField(19, "routeAnalysis", BooleanType(), required=False),
    identifier_field_ids=[1],
)

_ALIASES = "signal_id_aliases"
_ALIAS_SCHEMA = Schema(
    NestedField(1, "signalId", StringType(), required=True),
    NestedField(2, "externalId", StringType(), required=False),
    NestedField(3, "legacyId", StringType(), required=False),
    identifier_field_ids=[1],
)


def _fill_signal_ids(arrow_table):
    import pyarrow as pa

    rows = arrow_table.to_pylist()
    for row in rows:
        external_id = (json.loads(row["signalInputJson"] or "null") or {}).get("externalId")
        if row.get("signalId") is None and external_id:
            row["signalId"] = signal_id(external_id)
    return pa.Table.from_pylist(rows, schema=arrow_table.schema)


def get_signals_table(source: str):
    table = ensure_table(NAMESPACE, f"{source}_signals", _SCHEMA)
    if snapshot_predates_schema(table):
        table.overwrite(_fill_signal_ids(table.scan().to_arrow()))
    return table


def _na_to_none(value):
    try:
        return None if pd.isna(value) else value
    except (TypeError, ValueError):
        return value


def _to_column_dict(row: dict) -> dict:
    out = {k: _na_to_none(row.get(k)) for k in _COLUMNS if k != "signalInputJson"}
    out["signalInputJson"] = json.dumps(row.get("signalInput"), default=str)
    out["retracted"] = bool(out["retracted"])
    return out


def _from_column_dict(row: dict) -> dict:
    out = {k: (None if pd.isna(v) else v) for k, v in row.items()}
    out["signalInput"] = json.loads(out.pop("signalInputJson") or "null")
    return out


def upsert_signals(table, rows: list[dict]) -> None:
    if not rows:
        return
    import pyarrow as pa

    arrow_rows = [_to_column_dict(r) for r in rows]
    arrow_table = pa.Table.from_pylist(arrow_rows, schema=table.schema().as_arrow())
    table.upsert(arrow_table, join_cols=["externalId"])


def sync_state(row: dict) -> str:
    content_hash = (row.get("signalInput") or {}).get("contentHash")
    return f"{content_hash}|{int(bool(row.get('retracted')))}"


def signals_to_sync(table, can_update: bool) -> dict[str, list[dict]]:
    rows = [_from_column_dict(r) for r in table.scan().to_pandas().to_dict("records")]
    out: dict[str, list[dict]] = {"create": [], "probe": [], "update": []}
    for row in rows:
        if row.get("pushedAt") is None:
            if not row.get("retracted"):
                out["create"].append(row)
            elif can_update and row.get("pushedState") is None:
                out["probe"].append(row)
        elif can_update and sync_state(row) != row.get("pushedState"):
            out["update"].append(row)
    return out


def sync_hashes(table, external_ids: list[str]) -> dict[str, tuple[str | None, str | None]]:
    if not external_ids:
        return {}
    df = table.scan(
        row_filter=In("externalId", external_ids),
        selected_fields=("externalId", "signalInputJson", "pushedState"),
    ).to_pandas()
    out = {}
    for row in df.to_dict("records"):
        signal_input = json.loads(row["signalInputJson"] or "null") or {}
        pushed_state = None if pd.isna(row["pushedState"]) else row["pushedState"]
        out[row["externalId"]] = (signal_input.get("contentHash"), pushed_state)
    return out


def signals_in_groups(table, group_keys: list[str]) -> list[dict]:
    if not group_keys:
        return []
    df = table.scan(row_filter=In("groupKey", group_keys)).to_pandas()
    return [_from_column_dict(row) for row in df.to_dict("records")]


def stored_group_keys(table, external_ids: list[str]) -> dict[str, str | None]:
    if not external_ids:
        return {}
    df = table.scan(
        row_filter=In(term="externalId", literals=external_ids),
        selected_fields=("externalId", "groupKey"),
    ).to_pandas()
    return {row["externalId"]: _na_to_none(row["groupKey"]) for row in df.to_dict("records")}


def signals_by_external_ids(table, external_ids: list[str]) -> list[dict]:
    if not external_ids:
        return []
    df = table.scan(row_filter=In(term="externalId", literals=external_ids)).to_pandas()
    return [_from_column_dict(row) for row in df.to_dict("records")]


def signal_inputs_by_prefix(table, prefix: str) -> list[dict]:
    df = table.scan(
        row_filter=StartsWith(term="externalId", value=literal(prefix)), selected_fields=("signalInputJson",),
    ).to_pandas()
    return [json.loads(value) for value in df["signalInputJson"]]


def grouping_keys(table, external_ids: list[str]) -> dict[str, tuple[str | None, str | None]]:
    if not external_ids:
        return {}
    df = table.scan(
        row_filter=In("externalId", external_ids),
        selected_fields=("externalId", "districtKey", "glideCode"),
    ).to_pandas()
    return {
        row["externalId"]: (_na_to_none(row["districtKey"]), _na_to_none(row["glideCode"]))
        for row in df.to_dict("records")
    }


def existing_push_state(table, external_ids: list[str]) -> dict[str, dict]:
    if not external_ids:
        return {}
    df = table.scan(
        row_filter=In("externalId", external_ids),
        selected_fields=("externalId", "pushedAt", "pushedState"),
    ).to_pandas()
    return {
        row["externalId"]: {
            "pushedAt": None if pd.isna(row["pushedAt"]) else row["pushedAt"],
            "pushedState": None if pd.isna(row["pushedState"]) else row["pushedState"],
        }
        for row in df.to_dict("records")
    }


def get_aliases_table():
    return ensure_table(NAMESPACE, _ALIASES, _ALIAS_SCHEMA)


def upsert_aliases(rows: list[dict]) -> int:
    if not rows:
        return 0
    import pyarrow as pa

    table = get_aliases_table()
    result = table.upsert(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()), join_cols=["signalId"])
    return result.rows_updated + result.rows_inserted


def aliases_df() -> pd.DataFrame:
    return get_aliases_table().scan().to_pandas()


def postgres_ids(source: str) -> dict[str, str]:
    signal_ids = get_signals_table(source).scan(selected_fields=("signalId",)).to_pandas()["signalId"]
    legacy = dict(aliases_df()[["signalId", "legacyId"]].itertuples(index=False))
    return {sid: legacy.get(sid, sid) for sid in signal_ids.dropna()}
