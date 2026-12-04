---
status: staging
date: 2026-12-04
---

# A gx adapter builds its silver input without promoting a location in clear-api

`GXSource.to_silver_input` turns a record into a `CreateSignalInput`-shaped
dict. The adapters call the providers' builders with `promote=False`, so a
geoparser candidate is not promoted to an L4 location row in clear-api at
silver. The production connectors' `to_signal_input` may do that write.
`geoparsedData` is kept either way.

A fan-out source's `to_silver_inputs` is not covered by this: ReliefWeb
resolves the report's publisher with `resolveDataSource`, which creates the
data source row when it is missing.

Source: `src/clear_pipeline/defs/gx_pipeline/sources.py:105`
