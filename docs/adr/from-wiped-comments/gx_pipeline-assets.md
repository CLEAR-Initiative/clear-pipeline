# `src/clear_pipeline/defs/gx_pipeline/assets.py`

From commit `2bcff37`.

## Decisions

- **:1–5** Each generated def is bound to a module-level name
  (`gx_pipeline_def_<n>`) because `load_from_defs_folder` only discovers
  module-level definitions.

## Hacks to fix

None.
