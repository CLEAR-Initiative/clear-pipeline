# `src/clear_pipeline/defs/gx_pipeline/iceberg_signals.py`

From commit `2bcff37`.

## Decisions

- **:1–8** Gold signals are one Type-1 Iceberg table per source
  (`gold.<source>_signals`), upserted on `externalId`, no history
  (`docs/data-quality-medallion-implementation.md` §6). `signalInput` is a JSON
  string column. `groupKey` and `retracted` keep cross-poll supersession
  readable from gold (`retracted` is reversible). `pushedState` is the
  `sync_state` Postgres last received; a mismatch means the row needs an
  update.
- **:6–8, :243–245** `signalId` is the id the pipeline minted. Where Postgres
  kept an older id, `gold.signal_id_aliases` maps it: read Postgres ids through
  `postgres_ids`, never `signalId` alone. The SQL equivalent is in ADR-0016;
  change both together.
- **:59** One alias table for every source, because a Signal id is unique
  across sources.
- **:70–71** `_fill_signal_ids` does no prefix check: gold only holds rows that
  passed it, or that predate it.
- **:72, :122, :231** `pyarrow` is imported inside the functions that use it,
  to keep it out of module load.
- **:83–84, :87–88** `get_signals_table` creates or evolves the table toward
  `_SCHEMA`. While the snapshot predates the schema, the rows are rewritten
  (new columns projected as NULL), even when the table is empty: the stale
  snapshot, not its rows, is what breaks the upsert.
- **:94–95** `_na_to_none`: a partly-None string column holds NaN, which Arrow
  rejects ("Expected bytes, got a 'float' object").
- **:106–107** `retracted` is never written as NULL: readers treat it as
  two-valued. NaN is normalised first because `bool(float("nan"))` is True and
  would retract.
- **:130–131** `sync_state` (`"<contentHash>|<0/1>"`) is gold-only bookkeeping,
  never sent as `contentHash`.
- **:137–141** `signals_to_sync` returns `create` (unpushed, live), `probe`
  (unpushed, retracted, never probed: a create may have landed unrecorded) and
  `update` (Postgres holds an older `sync_state`). Never create-then-retract:
  the row would sit as `status=NEW`, which the drain selects. Filtered in
  pandas so a NULL `retracted` (migrated row) counts as live; an Iceberg filter
  would skip it.
- **:173–174** `signals_in_groups` returns retracted rows too: a later poll can
  reverse a retraction, so hiding them would make it one-way.
- **:197–199** `existing_push_state` exists because `upsert_signals` overwrites
  every column: a signal re-entering gold must carry `pushedAt`/`pushedState`
  forward or it reverts to unpushed and gets pushed again.
- **:225–228** `upsert_aliases` is keyed by `signalId`: re-recording a stored
  alias writes nothing and makes no Iceberg commit (PyIceberg skips an empty
  transaction).
- **:51–54** `routeOccurrence` is the router's per-item occurrence label, NULL
  for non-router sources and older rows. False means analysis-only: `_push`
  skips it when `router_gate_active`, so a stored analysis-only row is never
  pushed in a later run even though the reconcile gate only sees one batch.

## Hacks to fix

None.
