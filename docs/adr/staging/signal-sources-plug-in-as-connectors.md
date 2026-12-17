---
status: staging
date: 2026-12-07
---

# A new signal source is a new connector

All per-source code lives in a connector in `connectors.py`. Adding a source
means adding one connector to `CONNECTORS`. The factory turns each polled
connector into its ingest asset and poll sensor, and `assets.py` binds them
without change.

The drain stages in `stages.py` have one source-specific rule: drain-time
severity. Signals from `sudan-war-x` and the trusted manual sources get an
LLM severity at drain, and GDACS keeps its own level
(`_apply_llm_severity_at_drain`). A new source with no severity at ingest
must be added to that list.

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
place that pulls those fields out of its own payload. When the row has a
`rawS3Key`, the record is the parsed blob. When it has none, a polled
source's signal is skipped as `no_blob`, and any other source's signal gets
`record=None`, so `project` reads the clear-api row.

Source: origin/dev `defs/signals/assets.py:1-11`, `connectors.py:1-46` and
`connectors.py:86-94`. Applied at HEAD in
`src/clear_pipeline/defs/signals/connectors.py:38` (`SignalView`),
`connectors.py:541` (`CONNECTORS`), `factory.py:13` (`build_source_assets`),
`assets.py:4`, `stages.py:89-103` (`project_signal`) and `stages.py:234-249`
(drain-time severity).

## Known gaps (2026-12-08)

Nothing checks the two rules above, and two sources break them:

- ReliefWeb signals are stored under the report publisher's name. No connector
  matches those names, so `project_signal` returns `unknown_source` and the
  drain marks them `FAILED` ([clear #1939](https://www.exponential.im/w/clear/products/clear/tickets/1939)).
- IOM DTM Flash Alerts set no severity at ingest and are not on the drain-time
  severity list ([clear #1943](https://www.exponential.im/w/clear/products/clear/tickets/1943)).

The checks are tracked in [clear #1940](https://www.exponential.im/w/clear/products/clear/tickets/1940). What a complete source is:
[Release Standards, §6.2](https://www.exponential.im/w/clear/pages/cmvrxypy90005js08dekmnuzf).

