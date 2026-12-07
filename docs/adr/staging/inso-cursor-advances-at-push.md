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

Source: `src/clear_pipeline/defs/gx_pipeline/sources.py:478` (and `:505`,
`:569`, `:573`)
