# `src/clear_pipeline/defs/gx_pipeline/__init__.py`

From commit `2bcff37`.

## Decisions

- **:1–14** The gx pipeline is isolated from `defs/signals/` on purpose. It
  stands up the Dagster-native target architecture next to the production path
  (createSignal at poll time) and does not replace it yet. Nothing writes to
  clear-api before the per-source `<source>_push` asset; bronze, silver and
  gold are S3 or Iceberg artifacts.
- **:5–7** To add a data source, add a `GXSource` adapter to
  `sources.GX_SOURCES`. `factory.py` and `assets.py` need no change.

## Hacks to fix

None.
