---
status: staging
date: 2026-12-07
---

# A new signal source is a new connector and nothing else

All per-source code lives in a connector in `connectors.py`. Adding a source
means adding one connector to `CONNECTORS`. The factory turns each polled
connector into its ingest asset and poll sensor, `assets.py` binds them
without change, and the drain stages in `stages.py` are not source-specific.

The pipeline is stage-based, not source-vertical. Per-source ingest feeds one
shared set of drain stages (classify, group, alert, translate) for every
source. A connector sets two flags:

- `polled`: this pipeline polls the source. An ingest asset and a poll sensor
  write lake blobs and `createSignal(status=NEW, rawS3Key=...)`. When false,
  the signal is created elsewhere: by analysts (the trusted names), by an
  external poller (`sudan-war-x`) or by gx (IDMC, Sudan Witness, DTM Flash
  Alerts, INSO).
- `drained`: the classify and group stage processes its NEW signals. Every
  source is drained.

The drain reads only the `SignalView` and the clear-api `created` row, never a
source-specific model. A connector's `project(record, created)` is the one
place that pulls those fields out of its own payload. For a manual signal
there is no record, and `project` reads the clear-api row.

Source: origin/dev `defs/signals/assets.py:1-11`, `connectors.py:1-46` and
`connectors.py:86-94`. Applied at HEAD in
`src/clear_pipeline/defs/signals/connectors.py:38` (`SignalView`),
`connectors.py:541` (`CONNECTORS`), `factory.py:13` (`build_source_assets`),
`assets.py:4` and `stages.py:89` (`project_signal`).
