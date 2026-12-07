---
status: staging
date: 2026-12-07
---

# The earthquake layer keeps magnitude 5.5 and above by default

The USGS ingest asks the USGS FDSN service only for earthquakes of at least a
minimum magnitude. The default is 5.5, which the removed comment calls the
production default from "the spec".

The environment variable `USGS_MIN_MAGNITUDE` overrides it for one
environment. An empty or unset value falls back to 5.5. The value is read once,
when the code location loads.

A value that is not a number makes the code location fail to load. The
window, `USGS_WINDOW_DAYS`, falls back to its default instead.

Each run records the threshold in the asset's metadata as `min_magnitude`.

Open questions: which spec set 5.5? The removed section header names Expo
ticket #465. Which environments set `USGS_MIN_MAGNITUDE` is not checked here.

Source: origin/dev `defs/location_metadata/assets.py:517`. Applied at HEAD
in `src/clear_pipeline/defs/location_metadata/assets.py:465`, `assets.py:501`,
`assets.py:517` and `providers/usgs.py:36`.
