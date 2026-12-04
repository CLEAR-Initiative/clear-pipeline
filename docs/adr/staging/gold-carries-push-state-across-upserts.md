---
status: staging
date: 2026-12-04
---

# A row re-entering gold keeps its push state

`upsert_signals` overwrites every column of a gold row. When a signal that is
already in gold comes through again (a revision, a re-poll), `_gold` first
reads its current `pushedAt` and `pushedState` with `existing_push_state` and
copies them onto the new row.

Without that, the row would revert to unpushed, and `_push` would create it
again.

Source: `src/clear_pipeline/defs/gx_pipeline/iceberg_signals.py:192`
