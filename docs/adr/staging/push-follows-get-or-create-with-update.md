---
status: staging
date: 2026-12-04
---

# `_push` follows a create with an update when clear-api returns an older row

clear-api's `createSignal` is get-or-create. It can return a row that already
exists: one left by an earlier push that half failed, or one the production
poller created. That row may hold older content, or be retracted.

For a source with a content-update hook, `_push` compares the returned
`contentHash` and `retracted` flag with what it sent. If either differs, it
sends `updateSignalContent` straight away, so Postgres ends with the content
gold holds.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py:1111`
