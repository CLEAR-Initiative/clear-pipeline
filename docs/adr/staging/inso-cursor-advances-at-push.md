---
status: staging
date: 2026-12-04
---

# INSO's IMAP cursor is staged at bronze and advanced only when `_push` runs

INSO is read from a mailbox, so its watermark is the IMAP cursor
(`UIDVALIDITY:UID`), not a date. The cursor moves in two steps:

- `set_watermark`, called after a clean bronze batch, only stages the cursor
  `poll` reached;
- `commit_watermark`, called when `_push` runs, advances the cursor to the
  staged one.

So an email whose extract, silver or classify step fails is fetched again on
the next poll. Quarantined emails advance the cursor too: they are replayed
from `quarantine/`, not by rewinding the cursor.

`poll` first drops any cursor an earlier run staged but never committed. A
bronze that then fails does not stage again, and `_push` would otherwise commit
that stale cursor past an email that never reached gold.

A replay run (bronze config `replay: true`) reads the newest copy of each
record under `quarantine/<source>/` and never calls `poll` or
`set_watermark`. Its `_push` does not call `commit_watermark`: a cursor that
an earlier failed run staged stays uncommitted, and the next normal `poll`
drops it. A replay therefore never moves the cursor. `_push` deletes a
record's quarantine copies, older revisions included, only when every Signal
from that record is in clear-api.

Source: `src/clear_pipeline/defs/gx_pipeline/sources.py:412` (and `:414`,
`:445`, `:460`, `:463`); `src/clear_pipeline/defs/gx_pipeline/factory.py:156`
(and `:130`, `:918`, `:942-945`, `:1028`)
