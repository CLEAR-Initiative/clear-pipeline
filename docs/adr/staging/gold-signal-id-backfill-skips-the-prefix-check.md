---
status: staging
date: 2026-12-04
---

# Backfilling `signalId` in gold does not re-check the externalId prefix

When a gold table's snapshot predates the `signalId` column, its rows get a
`signalId` from their stored `signalInput.externalId`, with `signal_id`, not
with `mint`. The prefix check is skipped on purpose: a gold row either passed
that check at silver, or was written before the check existed. Rejecting the
older rows here would leave them without an id.

Source: `src/clear_pipeline/defs/gx_pipeline/iceberg_signals.py:65`
