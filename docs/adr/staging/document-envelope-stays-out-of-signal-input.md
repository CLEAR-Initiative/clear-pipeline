---
status: staging
date: 2026-12-04
---

# A document segment's envelope travels in its own column, never in `signalInput`

A document source (ReliefWeb) produces pre-routed segments that carry an
envelope: their chunks, images and the route decided upstream. `_silver` puts
the envelope in a separate `envelope` column. It never goes inside
`signalInput`, which is the stripped clear-api create input that the event
branch, gold and `_push` read and send.

`_route` and `_context` put the envelope back on the intake record with
`IntakeRecord.apply_envelope`. For a signal that is routed normally (not
pre-routed) the column is `None`, so sources without documents see no change.

INSO is pre-routed too: each of its rows carries an envelope with only the
route, see `inso-text-is-stored-before-push.md`.

Putting the envelope into `signalInput` would send chunks and image references
to clear-api and store them in gold.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py:395`
