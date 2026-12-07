---
status: staging
date: 2026-12-07
---

# Each HAPI row goes to the location at its finest admin level

A standard HAPI endpoint returns admin0, admin1 and admin2 rows in one
response. The ingest runs the response once for each of levels 0, 1 and 2.
At each level it keeps only the rows whose finest pcode is at that level, and
writes them to that level's locations.

So the national figure, such as a country's people in need, lands on the
admin0 location. Ingesting only the endpoint's own level would drop it.

Each row carries its parents' pcodes, so the finest level is the finest pcode
present: `admin2_code`, then `admin1_code`, then `location_code`.

Endpoints keyed on a custom field are single-level. Refugees and returnees
are keyed on `origin_location_code`: they run only at their own level, with no
finest-level filter.

A level with no rows is skipped. The run reports matched, unmatched and
upserted counts for each level of each country.

Source: origin/dev `defs/location_metadata/assets.py:195-198`. Applied at
HEAD in `src/clear_pipeline/defs/location_metadata/assets.py:146-171` and
`providers/hapi.py:214-224`, `hapi.py:242-250`.
