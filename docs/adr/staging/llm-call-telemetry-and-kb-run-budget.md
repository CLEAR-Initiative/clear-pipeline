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

`make_llm_provider` wraps the provider it returns in `_TelemetryProvider`. Around each
`complete_structured` / `complete_text`, the wrapper snapshots the provider's
`total_usage` and `total_cost_usd`, runs the call in a `try`, and in a `finally` emits
one structured log line on the `clear_pipeline.llm_telemetry` logger with the **deltas**:
role, model requested, model served, fallback used, input / output / cache-read token
deltas, and the cost delta. This is the single hook the ticket asked for; the 43 call
sites are untouched.

The deltas of `total_usage` / `total_cost_usd` — not `last_usage` — are the right unit.
A structured call can send an initial request, a parse-repair, and transport retries; a
fallback call bills a failed primary attempt before the fallback succeeds. Each provider
adds a response's tokens to `total_usage` and prices it into `total_cost_usd` **as it
returns** (so a model's long-prompt tier is applied per request, never to a sum of
requests), so the delta across the outer call captures every billed request at its right
price, and recording in `finally` captures them even when the call ultimately raises. A
call that billed nothing (a pure timeout) has a zero delta and is not recorded. A
fallback's cost is attributed to the served model, which lumps the failed primary's
tokens under the served model's label — acceptable, since the dollar total is the point.

The transport reuses what the repo already has. `managed_python_loggers` captures
`clear_pipeline.*` lines into the run's Dagster event log. The run-status sensor
(`defs/observability.py`) reads that log at run end, aggregates the telemetry lines per
role and model, and pushes `llm_calls_total`, `llm_cost_usd_total`,
`llm_input_tokens_total`, `llm_output_tokens_total`, and `llm_cache_read_tokens_total`.

The alternative was a process-global accumulator flushed on `atexit`. The event-log
route was chosen because the sensor is already a per-run push seam.

Every finished run is pushed, not only the latest. The run-status/duration/check gauges
still use `is_latest_finished` (they are "last run" status), but the LLM push runs
**before** that gate and uses a Pushgateway grouping key that includes the `run_id`, so
two runs of one job finishing close together both reach the gateway and neither clobbers
the other. Without this, the older run's cost would be dropped and the daily total would
undercount.

Gauges, not counters: each run pushes its own per-role totals. Prometheus counters reset
per process, and each Dagster run is its own process, so a counter would lose increments
between scrapes. Because every run is its own Pushgateway group, OpenObserve gets the
totals keyed by `run_id`; the "calls and cost per role per day" panel sums the latest
value per `run_id`, not the raw scrape points. The panel is an operator and clear-infra
action, not code in this repo. The per-run groups stay on the Pushgateway until it is
scraped and cleaned (its own retention / restart cycle) — the staging-buffer cost of
never dropping a run's totals.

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
`KB_MAX_COST_USD_PER_RUN` and gates new model work on `allow_more_spend`.

The charge is the **cost** delta across each operation (the `charging` context manager
in `llm_telemetry.py`), taken in a `finally`. Each provider prices every response as it
returns and accumulates `total_cost_usd`; the operation is charged the growth of that
total. This counts every request an operation makes — a repaired structured call, and
the six domain calls one datapoint extraction fires — and counts a billed operation that
then fails. It also prices each response on its **own** token count: pricing the summed
token delta would apply a model's long-prompt tier (e.g. `claude-haiku-5-5` above 100K
input tokens) to six 20K-token calls that never individually crossed it, charging five
times the real cost and stopping the run early.

The policy is: when the run passes the cap, stop making **new** model calls, finish
writing the work already computed, and log one line that names spent, cap, and role. It
does not fail the run and does not abort a call in flight — it keeps `RunBudget`'s
soft-cap contract and matches `defs/analysis/runtime.py`.

- **Weekly `enrich.py`** (`kb_contextualize`) is sequential. It gates at the report
  boundary and `break`s; reports already enriched are persisted, the rest resume on the
  next run. The asset surfaces `budget_spent_usd`, `budget_cap_usd`, and
  `budget_stopped` in its output metadata.
- **gx `router_context.ingest_intake_records`** (the live `reliefweb_gx` context
  branch). The gate lives **inside** `enrich_chunks`, after its cache read: a report
  whose complete enrichment is already cached is reused for free even when the run is
  over budget, and only an uncached, over-budget report falls back to its light chunks.
  Gating before the cache read (an earlier cut) would have let a later replace-all write
  overwrite a cached report's enriched rows with raw text — so the gate had to move past
  the cache. The datapoint back-half gates only the **fresh** six-call extraction: the
  free reuse path still runs and still re-keys its country into the aggregation refresh,
  so stale totals are not stranded when the cap is reached. The returned summary carries
  the three budget fields.

`RunBudget` gained a public `cap` property for these log lines.

### Accounting is approximate under concurrent enrichment

The gx context path enriches up to `KB_ENRICH_CONCURRENCY` reports in parallel over one
shared pair of providers. Both the telemetry record and the budget charge read a
`total_usage` / `total_cost_usd` delta around an operation, and both totals are bumped by
every thread, so under concurrency greater than one a delta can include another report's
requests. The
per-operation deltas are therefore mis-attributed between concurrent reports, though the
run-level sum stays right (every request is counted once); at concurrency one both are
exact. This is acceptable: `RunBudget` is a soft, advisory cap by design, and the gate
still stops a runaway run. Making per-report attribution exact would need a provider per
concurrent unit (as the analysis runtime does); that refactor is out of scope here.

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
