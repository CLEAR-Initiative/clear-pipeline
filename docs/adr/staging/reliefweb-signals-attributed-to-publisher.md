---
status: staging
date: 2026-12-04
---

# A ReliefWeb signal is attributed to the report's publisher and anchored at its country

ReliefWeb is an aggregator, not a source. A ReliefWeb signal's data source is
the organisation that published the report (OCHA, WFP, …), resolved per
report with clear-api's `resolveDataSource`, which creates the row when it is
missing. Each organisation therefore keeps its own reliability grade. The
knowledge-base and figures path follows the same contract.

There is no `reliefweb` data source row, and none should be created. The
deploy-time check `checks/data_sources` skips this source
(`requires_data_source_row = False`).

A document has no coordinates at silver. Each segment is anchored at the
report's country, resolved from its ISO3 code to a location id, because the
silver check blocks signals without a location.

Source: `src/clear_pipeline/defs/gx_pipeline/reliefweb_source.py:67` (and
`:195`)

## Known gap (2026-12-08)

This decision covers the data source row and says nothing about the drain. The
drain finds a signal's connector by its source name
(`signal-sources-plug-in-as-connectors.md`), and no connector matches a
publisher name. Every ReliefWeb signal from the first prod run was marked
`FAILED` ([clear #1939](https://www.exponential.im/w/clear/products/clear/tickets/1939)). Skipping the `data_sources` check also
removed the only reminder to add a connector.

