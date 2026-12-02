# `src/clear_pipeline/defs/gx_pipeline/reliefweb_source.py`

From commit `2bcff37`. The module docstring said a segment's `country_ids` is
empty; `to_silver_inputs` now resolves the report's country, so that part was
stale and is dropped.

## Decisions

- **:1–16** A ReliefWeb record is a document, so the adapter fans out like
  `InsoGXSource`. `extract` runs the document absorber
  (`providers.document_absorber.absorb_report`: parse, chunk, classify each
  chunk) once and stores the segments, so a rerun never re-parses the PDF or
  re-calls the chunk classifier. `to_silver_inputs` turns the stored segments
  into one pre-routed `CreateSignalInput` per section, each carrying its chunks
  and images. Polling reuses the per-country `ReliefWebConnector.fetch`, which
  stages the PDFs to S3; `extract` reads them back with its own S3 client
  because it only gets the parsed record.
- **:18–27, sources.py:619–623** `"reliefweb"` is in `ROUTER_SOURCES`. The
  document envelope travels as a separate `envelope` column through `_silver`,
  `_classify`, `_route` and `_context`, and never reaches gold or push:
  `_match` copies explicit columns only. The source has no
  `poll_interval_minutes`, so no poll sensor is built; the rollout is governed
  by the global `router_context_active` / `router_gate_active` flags, and the
  first run is a manual dev validation.
- **:29–32, :147–157** Figures run only behind `KB_CAPTURE_FIGURES`. `extract`
  crops figure regions and stores them to S3, and the context branch
  transcribes them. Cropping is gated on the same flag as transcription because
  it renders graphics-dense pages (memory-heavy) and nothing consumes the crops
  when transcription is off.
- **:51–53, :177–179** Figure crops go under `reliefweb/gx/figures/<report_id>/<page>-<hash>.png`,
  content-addressed so a re-extract overwrites itself. No iso3 in the key: the
  gx poll is global, unlike the weekly path (`reliefweb/kb/figures/<iso3>/…`).
- **:62–65** Weekly cron, Tuesday 07:00 UTC: an hour after the legacy
  `reliefweb_fetch_schedule` (06:00) so the two don't collide during the
  parallel validation. Built STOPPED; an operator enables it for the dev run,
  then for the cutover.
- **:67–70, :195–201** ReliefWeb is an aggregator, not a source: a signal is
  attributed to the report's publisher (OCHA, WFP, …), resolved per report
  with create-on-miss so each organisation keeps its reliability grade. So no
  fixed `data_sources` row is needed (`requires_data_source_row = False`, and
  `checks/data_sources` skips it). The report's country resolves to a location
  id so every segment has a location anchor: the silver check blocks a
  location-less signal, and a document has no lat/lng at silver.
- **:72–74** `resolves_district = False`: ReliefWeb anchors at the report's
  country, so a null `districtKey` is expected and the geo check skips it.
- **:83–89** `extraction_version` folds in the figure setting so toggling
  `KB_CAPTURE_FIGURES` re-extracts. Without the suffix, a report first
  extracted with figures off would reuse its imageless extraction forever.
- **:117–118** The bronze `external_id` is report-level; per-segment Signal ids
  are minted at silver from `to_silver_inputs`.

## Hacks to fix

- **:34–38, :96–98, :138, :141** V0 shortcuts: a fixed lookback window
  (`lookback_days`) stands in for a persisted poll watermark (`last_synced`
  returns None, `set_watermark` does nothing; re-fetching is idempotent through
  dedup on report id and externalId). PDF text extraction runs in-process, with
  no spawn-isolated worker.
- **:131–134** `api_source_id` returns `""`: the Protocol requires it, but
  ReliefWeb attributes per report, and `to_silver_inputs` ignores the value. It
  must not resolve a `"reliefweb"` data source, which does not and should not
  exist.
