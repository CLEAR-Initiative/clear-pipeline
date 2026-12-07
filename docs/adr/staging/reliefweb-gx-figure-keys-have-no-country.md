---
status: staging
date: 2026-12-04
---

# ReliefWeb figure crops from gx are stored under a prefix without a country

The weekly knowledge-base path stores figure crops under
`reliefweb/kb/figures/<iso3>/<format>`. The gx ReliefWeb job is not partitioned
by country, so its crops go under a separate, country-independent prefix:
`reliefweb/gx/figures/<report_id>/<page>-<content_hash>.png`.

The key is content-addressed within the report: re-extracting the same crop
overwrites the same object instead of adding a copy.

Source: `src/clear_pipeline/defs/gx_pipeline/reliefweb_source.py:51` (and
`:177`)
