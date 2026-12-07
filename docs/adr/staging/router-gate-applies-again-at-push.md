---
status: staging
date: 2026-12-04
---

# The router's analysis-only label is stored in gold and enforced again at push

For a source on the ingestion router, `_route` labels each row
occurrence and/or analysis. When `router_gate_active` is on, `_reconcile`
drops the rows that are not occurrences. That gate sees only the current
batch.

A row stored by an earlier shadow run, whose push failed, is retried from gold
later. `signals_to_sync` scans the whole gold table, so such a row would reach
`_push` without passing the reconcile gate again. To keep "analysis-only means
no Signal" true across runs:

- `_match` copies the label into gold's `routeOccurrence` column (NULL for
  sources without the router and for rows written before it);
- `_push`, when the gate is active, skips every create whose `routeOccurrence`
  is `False`.

The push filter is the only check that holds across runs. Remove it and a
leftover analysis-only row becomes a Signal.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py:1067` (and
`factory.py:921`; `iceberg_signals.py:46`)
