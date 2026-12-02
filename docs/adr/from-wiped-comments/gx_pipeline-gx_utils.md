# `src/clear_pipeline/defs/gx_pipeline/gx_utils.py`

From commit `2bcff37`.

## Decisions

- **:1–10** GX Core only, no GX Cloud: each check builds a throwaway
  in-process context, validates one pandas DataFrame and discards the context.
  No new service.
- **:6–9, :116–119** Failure policy: a structural failure (row count,
  table-wide uniqueness: no `unexpected_percent`) always blocks. A
  column-level failure blocks only past `block_threshold`; below it, it warns.
  Per-record isolation is the caller's job.
- **:17–20, :84** `great_expectations` is imported inside the function that
  uses it, not at module top. It costs hundreds of MB of RSS and only the gx
  jobs need it; keeping it off the import path keeps other run processes
  (translate, drains, ingests) small enough that concurrent runs don't OOM the
  cgroup. The same applies to every `import great_expectations as gx` in
  `factory.py`.
- **:51–53** `check_metadata` lists every expectation the suite ran, not only
  the failures, so the Dagster UI shows the suite on a passing run.
- **:77–82** Callers build the `gx.expectations.Expect*` instances next to the
  checkpoint they gate (in `factory.py`), so the suite sits beside its stage.
- **:102–105** GX types `expectation_config` and `success` as Optional. They
  are always set on a real run, but a batch that could not execute can leave
  them unset; that counts as a failed, blocking outcome instead of a crash.

## Hacks to fix

- **:24–26** `BLOCK_THRESHOLD = 0.5` ("more than half a batch failing a
  critical expectation") is a domain call that nobody has made. It is fixed as
  the default until per-source quality rules revisit it.
