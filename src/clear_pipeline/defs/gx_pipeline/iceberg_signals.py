"""Gold signals: one Type-1 Iceberg table per source (`gold.<source>_signals`),
upserted on `externalId`, no history (docs/data-quality-medallion-implementation.md §6).
`signalInput` is a JSON string column. `groupKey`/`retracted` keep cross-poll
supersession readable from gold (`retracted` is reversible). `pushedState` is
the `sync_state` Postgres last received; a mismatch means the row needs an update.
`signalId` is the id the pipeline minted (`signal_ids.py`). Where Postgres
kept an older id, `gold.signal_id_aliases` maps it: read Postgres ids
through `postgres_ids`, never `signalId` alone."""

import json

import pandas as pd
from pyiceberg.expressions import In
from pyiceberg.schema import Schema
from pyiceberg.types import BooleanType, DoubleType, LongType, NestedField, StringType

from clear_pipeline.defs.gx_pipeline.iceberg_catalog import (
    NAMESPACE,
    catalog,
    ensure_namespace,
)
from clear_pipeline.defs.gx_pipeline.signal_ids import signal_id

_COLUMNS = [
    "externalId", "eventId", "relevanceScore", "eventType", "districtKey",
    "matchOutcome", "severity", "populationAffectedContribution",
    "casualtiesContribution", "createdAt", "pushedAt", "signalInputJson",
    "groupKey", "retracted", "pushedState", "signalId", "routeOccurrence",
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
    # The ingestion router's per-item occurrence label (C-1445 slice 3). NULL for
    # non-router sources and rows that predate the router. False = analysis-only:
    # `_push` skips it when `router_gate_active`, so a stored analysis-only row can
    # never be pushed cross-run even though the reconcile gate is batch-scoped.
    NestedField(17, "routeOccurrence", BooleanType(), required=False),
    identifier_field_ids=[1],
)

# One table for every source: a Signal id is unique across sources.
_ALIASES = f"{NAMESPACE}.signal_id_aliases"
_ALIAS_SCHEMA = Schema(
    NestedField(1, "signalId", StringType(), required=True),
    NestedField(2, "externalId", StringType(), required=False),
    NestedField(3, "legacyId", StringType(), required=False),
    identifier_field_ids=[1],
)


def _ensure_columns(cat, identifier: str, table):
    """Add any `_SCHEMA` column the table lacks (`_SCHEMA` applies only at
    create), then rewrite the rows if the current snapshot predates the schema.
    `Table.upsert` scans via `use_ref("main")`, which PyIceberg 0.12.0 projects
    through that snapshot's schema, so a pre-evolution snapshot breaks the next
    upsert ("Target schema's field names are not matching"). The two steps are
    separate commits; keying the rewrite on the snapshot's `schema_id`, not on
    missing columns, lets a run interrupted between them resume. Loads the
    table into memory."""
    missing = [f for f in _SCHEMA.fields if f.name not in table.schema().column_names]
    if missing:
        with table.update_schema() as update:
            for field in missing:
                update.add_column(field.name, field.field_type)
        table = cat.load_table(identifier)

    snapshot = table.current_snapshot()
    if snapshot is None or snapshot.schema_id == table.metadata.current_schema_id:
        return table
    # Projects the new columns as NULL. Rewritten even when empty: the stale
    # snapshot, not its rows, is what breaks the upsert.
    table.overwrite(_fill_signal_ids(table.scan().to_arrow()))
    return cat.load_table(identifier)


def _fill_signal_ids(arrow_table):
    """A NULL `signalId` minted from the row's stored signalInput.externalId.
    No prefix check: gold only holds rows that passed it, or predate it."""
    import pyarrow as pa  # lazy — keep the heavy arrow import out of module load

    rows = arrow_table.to_pylist()
    for row in rows:
        external_id = (json.loads(row["signalInputJson"] or "null") or {}).get("externalId")
        if row.get("signalId") is None and external_id:
            row["signalId"] = signal_id(external_id)
    return pa.Table.from_pylist(rows, schema=arrow_table.schema)


def get_signals_table(source: str):
    """The `gold.<source>_signals` table, created on first use and migrated
    up to `_SCHEMA` if it predates a column."""
    cat = catalog()
    ensure_namespace(cat, NAMESPACE)
    identifier = f"{NAMESPACE}.{source}_signals"
    if not cat.table_exists(identifier):
        return cat.create_table(identifier, schema=_SCHEMA)
    return _ensure_columns(cat, identifier, cat.load_table(identifier))


def _na_to_none(value):
    """pandas NaN -> None. A partly-None string column (`["ev-1", None]`) holds
    NaN, which Arrow rejects ("Expected bytes, got a 'float' object")."""
    try:
        return None if pd.isna(value) else value
    except (TypeError, ValueError):
        # Non-scalar (dict/list): pd.isna returns an array; not missing.
        return value


def _to_column_dict(row: dict) -> dict:
    out = {k: _na_to_none(row.get(k)) for k in _COLUMNS if k != "signalInputJson"}
    out["signalInputJson"] = json.dumps(row.get("signalInput"), default=str)
    # Never write NULL: readers treat `retracted` as two-valued. NaN is
    # normalized above because `bool(float("nan"))` is True (would retract).
    out["retracted"] = bool(out["retracted"])
    return out


def _from_column_dict(row: dict) -> dict:
    out = {k: (None if pd.isna(v) else v) for k, v in row.items()}
    out["signalInput"] = json.loads(out.pop("signalInputJson") or "null")
    return out


def upsert_signals(table, rows: list[dict]) -> None:
    """Write-or-update by `externalId` — Type-1, no history kept."""
    if not rows:
        return
    import pyarrow as pa  # lazy — keep the heavy arrow import out of module load

    arrow_rows = [_to_column_dict(r) for r in rows]
    arrow_table = pa.Table.from_pylist(arrow_rows, schema=table.schema().as_arrow())
    table.upsert(arrow_table, join_cols=["externalId"])


def sync_state(row: dict) -> str:
    """What Postgres should hold for this row: ``"<contentHash>|<0/1>"``.
    Gold-only bookkeeping, never sent as ``contentHash``."""
    content_hash = (row.get("signalInput") or {}).get("contentHash")
    return f"{content_hash}|{int(bool(row.get('retracted')))}"


def signals_to_sync(table, can_update: bool) -> dict[str, list[dict]]:
    """Rows `_push` must send: ``create`` (unpushed, live), ``probe`` (unpushed,
    retracted, never probed: a create may have landed unrecorded), ``update``
    (Postgres holds an older ``sync_state``). Never create-then-retract: the row
    would sit as `status=NEW`, which the drain selects. Filtered in pandas so a
    NULL `retracted` (migrated row) counts as live; an Iceberg filter would skip it."""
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
    """``{externalId: (contentHash, pushedState)}`` for these rows — what the
    bronze skip compares a freshly polled hash against."""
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
    """Every gold row in these `groupKey`s, retracted ones included: a later
    poll can reverse a retraction, so hiding them would make it one-way."""
    if not group_keys:
        return []
    df = table.scan(row_filter=In("groupKey", group_keys)).to_pandas()
    return [_from_column_dict(row) for row in df.to_dict("records")]


def grouping_keys(table, external_ids: list[str]) -> dict[str, tuple[str | None, str | None]]:
    """Stored ``{externalId: (districtKey, eventType)}``: the grouping key a
    revised row was last classified under, for `_gold`'s drift check."""
    if not external_ids:
        return {}
    df = table.scan(
        row_filter=In("externalId", external_ids),
        selected_fields=("externalId", "districtKey", "eventType"),
    ).to_pandas()
    return {
        row["externalId"]: (_na_to_none(row["districtKey"]), _na_to_none(row["eventType"]))
        for row in df.to_dict("records")
    }


def existing_push_state(table, external_ids: list[str]) -> dict[str, dict]:
    """Current ``{pushedAt, pushedState}`` per `externalId`. `upsert_signals`
    overwrites every column, so a signal re-entering gold must carry these
    forward or it reverts to unpushed and gets re-pushed."""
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
    """`gold.signal_id_aliases`, created on first use."""
    cat = catalog()
    ensure_namespace(cat, NAMESPACE)
    if not cat.table_exists(_ALIASES):
        return cat.create_table(_ALIASES, schema=_ALIAS_SCHEMA)
    return cat.load_table(_ALIASES)


def upsert_aliases(rows: list[dict]) -> int:
    """Record ``{signalId, externalId, legacyId}``: Postgres kept ``legacyId``
    for this Signal. Returns how many rows were new or changed. Keyed by
    `signalId`: re-recording a stored alias writes nothing and makes no
    Iceberg commit (PyIceberg skips an empty transaction)."""
    if not rows:
        return 0
    import pyarrow as pa  # lazy — keep the heavy arrow import out of module load

    table = get_aliases_table()
    result = table.upsert(pa.Table.from_pylist(rows, schema=table.schema().as_arrow()), join_cols=["signalId"])
    return result.rows_updated + result.rows_inserted


def aliases_df() -> pd.DataFrame:
    return get_aliases_table().scan().to_pandas()


def postgres_ids(source: str) -> dict[str, str]:
    """``{signalId: Postgres id}`` for every gold row of ``source``: the
    alias's `legacyId` when there is one, else `signalId` itself. The SQL
    equivalent is in ADR-0016: change both together."""
    signal_ids = get_signals_table(source).scan(selected_fields=("signalId",)).to_pandas()["signalId"]
    legacy = dict(aliases_df()[["signalId", "legacyId"]].itertuples(index=False))
    return {sid: legacy.get(sid, sid) for sid in signal_ids.dropna()}
