---
status: staging
date: 2026-12-04
---

# gx imports its heavy libraries inside the functions that use them

`great_expectations` costs hundreds of MB of resident memory, and only the gx
jobs need it. Every other run process (translate, drains, ingests) imports the
gx package graph too. Importing heavy libraries at module level would make
every run process large, and concurrent runs would exceed the memory limit of
the container's cgroup.

So these imports stay inside the functions that use them:

- `great_expectations`, in `validate_dataframe` and in each GX asset check;
- `pyarrow`, in the Iceberg signal helpers;
- the knowledge-base writer and the embedding client, in the `_context` asset,
  so they load only when the context write is on, and never on the shadow path.

Do not hoist them to the top of the module.

Source: `src/clear_pipeline/defs/gx_pipeline/gx_utils.py:17` (and
`gx_utils.py:84`; `factory.py:543`, `:1184`, `:1201`, `:1223`, `:1244`,
`:1253`, `:1263`; `iceberg_signals.py:67`, `:117`, `:222`)
