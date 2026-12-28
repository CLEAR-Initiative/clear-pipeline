---
status: staging
date: 2026-12-28
---

# Count every LLM call, and stop a knowledge-base run over budget

Nobody could say what a Signal or a report costs. The providers held token counts
in memory and dropped them, only the analysis module priced its calls, and the
knowledge-base cost cap was read into config and never enforced (architecture
review R-50). On 10 Nov prod ran out of OpenRouter credit and nothing warned
([#1404](https://www.exponential.im/w/clear/products/clear/tickets/1404)). This
change counts every call and enforces the cap. It implements clear
[#1895](https://www.exponential.im/w/clear/products/clear/tickets/1895).

## One price table

`usd_for(model, usage)` and the price table now live in
`src/clear_pipeline/llm_telemetry.py`. The analysis module (`defs/analysis/budget.py`)
imports the same `usd_for`, so analysis cost and per-call cost price from one table
(R-50 asked for one source of truth). The table carries the Anthropic models and the
OpenRouter slugs the nine roles run on dev and prod; the OpenRouter numbers come from
`defs/evals/candidates.py`. An unknown model is counted at $0 with a warning, so a
pricing gap degrades to under-counting rather than crashing a run. The Anthropic
long-prompt tier for `claude-haiku-5-5` is kept (a report sent as a cached prefix
crosses 100K input tokens routinely).

## Count every call: one hook, read through the event log

`make_llm_provider` wraps the provider it returns in `_TelemetryProvider`. After each
`complete_structured` / `complete_text`, the wrapper emits one structured log line on
the `clear_pipeline.llm_telemetry` logger: role, model requested, model served,
fallback used, input tokens, output tokens, cache-read tokens, and cost. This is the
single hook the ticket asked for; the 43 call sites are untouched.

The transport reuses what the repo already has. `managed_python_loggers` captures
`clear_pipeline.*` lines into the run's Dagster event log. The run-status sensor
(`defs/observability.py`) already reads that log at run end and pushes per-run gauges,
and it is clobber-safe (`is_latest_finished` pushes only the latest finished run of a
job). The sensor now also aggregates the telemetry lines per role and model and pushes
`llm_calls_total`, `llm_cost_usd_total`, `llm_input_tokens_total`,
`llm_output_tokens_total`, and `llm_cache_read_tokens_total` under a distinct
Pushgateway grouping key, so the LLM metrics never clobber the run metrics.

The alternative was a process-global accumulator flushed on `atexit`. The event-log
route was chosen because the sensor is already the clobber-safe, per-run push seam;
the accumulator would have needed a per-process Pushgateway grouping key that leaves
stale groups on the gateway.

Gauges, not counters: each run pushes its own per-role totals at run end. Prometheus
counters reset per process, and each Dagster run is its own process, so a counter would
lose increments between scrapes. OpenObserve sums the per-run gauges to "calls and cost
per role per day". The OpenObserve panel itself is an operator and clear-infra action,
not code in this repo.

### Cache-read tokens widen `last_usage`

`provider.last_usage` and `total_usage` now carry a third key, `cache_read_tokens`
(from Anthropic's `cache_read_input_tokens`, and from the OpenAI-compatible
`prompt_tokens_details.cached_tokens` when present; 0 otherwise). The `LLMProvider`
Protocol docstring still describes the two-key shape. The repo's comment check refuses
an edited docstring, so the docstring is left as is and this ADR is the correction of
record: `last_usage` and `total_usage` are `{input_tokens, output_tokens,
cache_read_tokens}`.

### The prompt-version label is deferred

The ticket lists a prompt-version label. The provider layer does not know a prompt
version; prompts live in `providers/prompts/` and no version reaches
`providers/llm.py`. Adding it would touch every call site, so it is a follow-up. Every
other counter in the ticket is emitted.

## Stop a knowledge-base run over budget

`RunBudget` was built but unwired outside analysis. It is now wired into the two
knowledge-base enrichment paths. Each builds a `RunBudget` from
`KB_MAX_COST_USD_PER_RUN`, charges it after every context / extraction / datapoint
call with the shared `usd_for`, and gates the next report on `allow_more_spend`.

The policy is: when the run passes the cap, stop making new LLM calls, finish writing
the work already computed, and log one line that names spent, cap, and the role that
went over. It does not fail the run and does not abort a call in flight — it keeps
`RunBudget`'s soft-cap contract and matches `defs/analysis/runtime.py`.

- **Weekly `enrich.py`** (`kb_contextualize`) is sequential. It gates at the report
  boundary and `break`s; reports already enriched are persisted, the rest resume on the
  next run. The asset surfaces `budget_spent_usd`, `budget_cap_usd`, and
  `budget_stopped` in its output metadata.
- **gx `router_context.ingest_intake_records`** (the live `reliefweb_gx` context
  branch) gates per report inside `_enrich_reports`: an over-budget report falls back to
  its light chunks (the same path a failed enrich already takes) instead of enriching.
  The datapoint back-half is gated the same way. The returned summary carries the three
  budget fields.

`RunBudget` gained a public `cap` property for these log lines.

### Accounting is approximate under concurrent enrichment

The gx context path enriches up to `KB_ENRICH_CONCURRENCY` reports in parallel over one
shared pair of providers. `provider.last_usage` is "the last call that finished", so
under concurrency greater than one both the telemetry cost and the budget charge can
mis-attribute a call's usage. The totals are therefore approximate while concurrency is
above one, and exact at one. This is acceptable: `RunBudget` is a soft, advisory cap by
design, and the gate still stops a runaway run. Making it exact would need a provider
per concurrent unit (as the analysis runtime does); that refactor is out of scope here.

## Tests

`usd_for`, `record_llm_call`, the event-log parse and aggregate, the `_TelemetryProvider`
wrapper, the metrics registry, the sensor push, the `_enrich_reports` budget gate, and
`charge` are unit-tested. The weekly `enrich.py` asset has no full fake harness (its
tests cover helpers), so its gate and charge are covered through the shared primitives
rather than an asset-level test.

## Out of scope

- The prompt-version counter label.
- The OpenObserve panel (operator / clear-infra).
- A provider per concurrent unit for exact accounting under parallel enrichment.
