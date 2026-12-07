---
status: staging
date: 2026-12-04
---

# Bronze advances the poll watermark only after a clean batch, as its last step

`<source>_bronze` moves the source's watermark to the poll start time only when
every polled record was written. If one record fails, the watermark holds, and
the next poll fetches the same window again. This is the same rule the
production `defs/signals` factory follows.

The watermark is set at the very end of the step, after the Iceberg read that
skips unchanged rows. Any exception raised before that point, the Iceberg read
included, therefore also holds the watermark. Moving the call earlier would let
a failed step lose a window.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py:262` (and
`sources.py:101`)
