---
status: staging
date: 2026-12-04
---

# Only a source that is ingested by gx alone gets a poll sensor

A source gets a gx poll sensor only when it sets `poll_interval_minutes`, and
it sets it only when the gx job is its sole ingestion path (IDMC, Sudan
Witness, DTM Flash Alerts, INSO). The other sources share their watermarks and
seen-sets with the `defs/signals` poll. A second poller on them would race the
first one.

The sensor is built `RUNNING`: a new sensor name inherits no on/off state from
the Dagster UI, so a `STOPPED` default would leave a new source unpolled until
someone turns it on.

A source with a seen-set (ACLED, Darfur24) is marked seen by gx itself, with
`mark_seen`, and only after `_push` confirms the create. gx runs apart from the
`defs/signals` drain, so it cannot rely on the drain to fill the seen-set.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py:1304` (and
`sources.py:271`, `sources.py:113`)
