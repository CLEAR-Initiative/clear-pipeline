# `src/clear_pipeline/defs/gx_pipeline/signal_ids.py`

From commit `2bcff37`. Already covered by [ADR 0016](../0016-gx-pipeline-mints-signal-ids.md).

## Decisions

- **:1–8** Signal ids are `uuid5(NAMESPACE, externalId)`, with externalId the
  prefixed key clear-api dedupes on (`idmc:123`). clear-api stores it as
  `signals.id` (clear-api ADR-0023), so a lake record can name its Signal
  before Postgres has seen it. The id depends on the exact bytes of the
  externalId: never change `NAMESPACE`, a provider's `ID_PREFIX`, or how a
  source builds its externalId.
- **:14–15** `NON_PIPELINE_PREFIXES` (`x:`, `whatsapp:`, `url:`) are minted by
  clear-api outside the pipeline (X ingest, ground promotion, case
  acceptance). No pipeline prefix may overlap them.

## Hacks to fix

None.
