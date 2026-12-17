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
from `quarantine/`, not by rewinding the cursor. An LLM answer that is empty,
cut off or invalid against the schema quarantines its email. If it failed the
run, the next poll would read the same email again, and an answer that fails
each time would block every later email. A network or provider error still
fails the run, so the next poll retries it.

`poll` first drops any cursor an earlier run staged but never committed. A
bronze that then fails does not stage again, and `_push` would otherwise commit
that stale cursor past an email that never reached gold.

A replay run (bronze config `replay: true`) reads the newest copy of each
record under `quarantine/<source>/` and never calls `poll` or
`set_watermark`. Its `_push` does not call `commit_watermark`: a cursor that
an earlier failed run staged stays uncommitted, and the next normal `poll`
drops it. A replay therefore never moves the cursor.

A copy leaves quarantine in `_push`, which deletes all of the record's
copies, older revisions included. It does so only when every incident that
silver produced from the record is in gold and none of them still waits to
be pushed. One INSO email holds several incidents, and silver can drop one
of them (for example an `externalId` without the source prefix). So silver
lists every incident of a quarantined record under `incidents` in the
copy's sidecar. An incident that never reaches gold keeps the copy, and
each replay sends the record again.

The Analysis and Advice text of an email is not an incident: see
`inso-text-is-stored-before-push.md` for how it holds and releases the copy.

Source: `src/clear_pipeline/defs/gx_pipeline/sources.py` (`MailboxGXSource`:
`poll`, `replay_record`, `set_watermark`, `commit_watermark`);
`src/clear_pipeline/defs/gx_pipeline/factory.py` (`_replay`, `_bronze`,
`_silver`, `_push`, `_release_quarantine`)
