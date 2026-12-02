# `src/clear_pipeline/defs/gx_pipeline/iceberg_events.py`

From commit `2bcff37`.

## Decisions

None.

## Hacks to fix

- **:1–17, :41–42** Gold events (SCD2) persistence is a stub: every function
  is a no-op, and `merge_event` returns a fresh version-1 row so callers need no
  stub-aware branch. It is paused until a decision on keeping it in sync with
  clear-api's own Event table (today both would be written independently, with
  no single source of truth); see `docs/data-quality-medallion-implementation.md` §6.
  `factory.py`'s temporal, match and gold stages still cluster events in
  memory, but nothing about events is persisted or pushed. The last real
  implementation is at commit `2bba996`:
  `git checkout 2bba996 -- src/clear_pipeline/defs/gx_pipeline/iceberg_events.py`.
  Reverting the stub commit would also undo unrelated work (ACLED/Darfur24
  wiring, gold signals on Iceberg).
