---
status: staging
date: 2026-12-07
---

# A country's ISO2 code comes from an explicit map, never from its ISO3 prefix

clear-api keys a country's admin0 location by its ISO2 code ("SD"). The
location-metadata ingests loop over the pipeline countries by their ISO3 code
("SDN"), which HAPI and IOM DTM use to scope a request. The HAPI, IOM DTM,
ACAPS and USGS ingests convert ISO3 to ISO2 with an explicit map,
`_ISO3_TO_ISO2`, which lists the three pipeline countries: Sudan, Afghanistan
and Venezuela.

They never take the first two letters of the ISO3 code. That is wrong for
many countries: IRQ would become IR, which is Iran, and CHN would become CH,
which is Switzerland.

A country missing from the map gets no ISO2 code. Its rows then resolve only
by exact pcode. The admin0 lookup by ISO2 and the lookup by name both need the
ISO2 code, so they return nothing and the row is counted as unmatched. A row
is never written to another country's location.

The map must be updated by hand when clear-api adds a pipeline country.

Source: origin/dev `defs/location_metadata/assets.py:68-73` and the
`_resolve` docstring at `assets.py:141-145`. Applied at HEAD in
`src/clear_pipeline/defs/location_metadata/assets.py:37-41` and
`assets.py:101-115`.
