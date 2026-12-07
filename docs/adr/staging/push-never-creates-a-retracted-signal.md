---
status: staging
date: 2026-12-04
---

# `_push` never creates a Signal only to retract it

`signals_to_sync` sorts gold rows into three actions for `_push`:

- `create`: never pushed and live;
- `probe`: never pushed, retracted, and never probed. A create may have landed
  in clear-api without gold recording it, so `_push` sends the retraction as
  an update and ignores "not found";
- `update`: Postgres holds an older `sync_state` than gold.

A retracted row that was never pushed is not created. Created then retracted,
it would sit in clear-api as `status=NEW`, which the drain selects.

The selection is done in pandas, not with an Iceberg row filter, so that a
NULL `retracted` (a row written before the column) counts as live. An Iceberg
filter on `retracted` would skip it.

Source: `src/clear_pipeline/defs/gx_pipeline/iceberg_signals.py:132`
