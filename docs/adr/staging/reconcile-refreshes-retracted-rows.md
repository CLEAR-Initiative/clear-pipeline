---
status: staging
date: 2026-12-04
---

# Reconcile refreshes the stored content of retracted rows, and drops superseded new rows

`_reconcile` resolves supersession groups against every gold row in the groups
the poll touched. These rules keep those groups correct over time.

**Retracted rows are refreshed by reconcile.** A row with the verdict
`retract` skips `_gold`'s overwrite. If reconcile did not write its fresh
`signalInput` back, its stored `rawData` would freeze, and a later poll that
does not re-send it would resolve the group from a stale role. So for every
gold row that is in this batch, reconcile writes the fresh content, whether or
not its `retracted` flag changes: a retracted row can still be revised. The
flag and the content are updated independently.

**Superseded batch rows are dropped, not stored as retracted.** A row that
arrives in this batch already superseded never reaches gold. It was never
pushed, so there is nothing to retract downstream.

**Retraction is reversible.** A later poll can bring a retracted row back.
So `signals_in_groups` returns the retracted rows of a group too: hiding them
would make a retraction one-way. A source's `resolve_group` gives a verdict
for every member of the group it is given (`"retract"` drops the row, any
other verdict keeps it), and the verdict can change when the group changes.
`group_member` places a row from its stored `rawData` only, so a row polled now
and a row read back from gold are compared in the same way.

**Reconcile runs before `_geo` and `_match`.** A retracted or superseded row
must never reach `_match`, which adds each row to its event's severity and
casualties. Classification runs before reconcile; reconcile does not change
the classifier's inputs, so a row dropped after classification costs a few
classifier calls and never gets a wrong label.

**Gold is read with a plain call.** `_reconcile` reads gold with
`iceberg_signals`, not through an `AssetIn` on `<source>_gold`: gold depends on
reconcile, so that input would make a cycle.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py:637` (and `:673`,
`:696`, `:599`; `iceberg_signals.py:168`; `sources.py:334`, `:339`)
