---
status: staging
date: 2026-12-04
---

# The `quarantine_empty` check is attached to `_push`, the last asset

A source with the quarantine hook gets a blocking `quarantine_empty` check
that turns the run red when the run quarantined any record, or rejected an
email for its sender ([ADR-0020](../0020-mailbox-files-are-stored-at-bronze.md)).
The check is on
`<source>_push`, the last asset of the job, not on bronze, extract or silver.

At that point the batch's good records have already gone all the way to
clear-api. Blocking there fails the run without holding anything back. On an
earlier asset, one bad email would stop every good record of the batch.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py:1278`
