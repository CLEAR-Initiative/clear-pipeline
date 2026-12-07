---
status: staging
date: 2026-12-04
---

# Bronze skips a polled row only when both gold and Postgres hold its hash

For a source with a content hash, `_bronze` drops a polled row as unchanged
only when two things are true: gold's stored `contentHash` equals the polled
hash, and gold's `pushedState` says Postgres received that same hash.

Either check alone misses a revert after a failed push. A row goes from `h1`
to `h2`, gold stores `h2`, the push fails, then the source reverts to `h1`.
Gold alone says `h1` is new; `pushedState` alone says `h1` is in Postgres. Only
both together see that Postgres holds `h1` and gold must be brought back to it.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py:130`
