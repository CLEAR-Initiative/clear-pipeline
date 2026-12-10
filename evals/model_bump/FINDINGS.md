# C-1816 — datapoints + vision role eval: `claude-haiku-4-5` → `claude-haiku-5-5`

Real-reports-vs-oracle eval for the Claude 4.x→5.5 half of clear-infra PR #129,
mirroring the context-role method (semantic cosine over `voyage-3-large`).
Candidate = the PR model (`claude-haiku-5-5`); oracle = the pre-PR prod model
(`claude-haiku-4-5`). A self-consistency baseline (oracle vs **itself**) gives
the nondeterminism ceiling each score is read against.

Run with `evals/model_bump/eval.py` (reuses the production step functions:
`defs/evals/runner.run_datapoints` over the real `DOMAINS` loop, scored by the
production `defs/evals/scoring.score_datapoints`; vision replicates
`providers.vision.transcribe_figure` over figures rendered with the production
`pdf_regions`+`pdf_render` path, scored by voyage cosine over
`flatten_transcription`). Corpus: the 6 Sudan PDFs in `evals/reports/`.

## Headline

The swap is **supported for the three Haiku roles** (datapoints, vision,
translate): haiku-5-5 tracks haiku-4-5 within the noise floor on datapoints and
translate, at a modest acceptable gap on vision, ~8–12× cheaper. The C-1816
gate-3 truncation fear (Haiku 5.5 thinking eating a small `max_tokens` budget on
the forced-tool structured call) **was not observed**.

**But the `narrative` role's move to `claude-sonnet-5-5` is a hard blocker.**
Sonnet 5.5 removed forced `tool_choice`, and the pipeline's `complete_structured`
sends `tool_choice={"type":"tool",…}` unconditionally
([`providers/llm.py:497`](../../src/clear_pipeline/providers/llm.py)), so every
structured narrative call returns `400 invalid_request_error: tool_choice: type
"tool" and "any" are not supported for this model`. Worse, the generator swallows
the 400 and returns an empty component, so it fails **silently**: situation
analyses come back all-empty, the `all_empty` guard skips the upsert, and nothing
is written. Narrative must stay on sonnet-4-6 until `complete_structured` is
adapted for the 5.5 family (see Narrative section).

| metric | ceiling: 4-5 vs 4-5 | bump: 4-5 vs 5-5 | % of ceiling |
|---|---|---|---|
| datapoints `figure_f1` | 0.666 | 0.499 | 75% |
| datapoints `value_agreement` | 0.798 | 0.715 | 90% |
| datapoints `domain_presence_parity` | 1.000 | 1.000 | 100% |
| vision mean cosine | 0.972 | 0.880 | 91% |
| translate mean cosine (ar/es/fr) | 0.973 | 0.970 | 100% |
| narrative (sonnet-4-6→**sonnet-5-5**) | — | **400 / BLOCKED** | — |

(Datapoints + vision: `claude-haiku-4-5`→`claude-haiku-5-5` over the 6-report
corpus, `eval.py`. Translate: the same model move over 4 authored entities into
ar/es/fr, `translate_eval.py`.)

## Datapoints — the gap is mostly nondeterminism

`figure_f1 = 0.50` looks alarming against a 1.0 scale, but datapoints extraction
is inherently noisy: haiku-4-5 scored against **itself** only reaches
`figure_f1 = 0.666` (figure counts swing run-to-run, e.g. DTM 27 vs 39, Sudan
Crisis 110 vs 79, for the *same* model). Against that 0.666 ceiling, haiku-5-5
reaches 75% on figure overlap and 90% on value-agreement (figures both models
extract agree within 1%). Domain-presence parity is a flat 1.00 throughout. So
haiku-5-5 is modestly noisier than pure resampling but does not meaningfully
diverge in *what numbers it reads* — it mainly disagrees on *how many* figures
to pull, which the oracle disagrees with itself about almost as much.

Per-report (bump run), `ref/cand` = oracle/candidate figure counts:

| report | fig_f1 | value_agreement | ref/cand |
|---|---|---|---|
| DTM Sudan Displacement | 0.256 | 0.727 | 11 / 75 |
| Protection Cluster alert | 0.141 | 0.800 | 61 / 10 |
| Sudan Country Brief | 0.733 | 0.595 | 53 / 48 |
| Sudan_Crisis | 0.350 | 0.500 | 122 / 61 |
| UNFPA El Obeid | 0.512 | 0.667 | 34 / 48 |
| market-monitor | 1.000 | 1.000 | 19 / 19 |

## Vision — a real but modest model shift

Vision transcription is stable to resampling (haiku-4-5 vs itself = **0.972**
cosine), so haiku-5-5's **0.880** is a genuine ~0.09 model difference, not noise
— still a good tracking level (in line with the context role's 0.90), but the
one place where 5-5 actually transcribes figures somewhat differently. A few
calls on both models returned a transcription as XML/CDATA instead of a JSON
list (pydantic validation failure) — a pre-existing JSON-shape robustness issue,
not specific to 5-5.

## Translate — at the noise floor

The `translate` role (ar/es/fr; `translate_eval.py`, replicating the production
`_translate_call` body over 4 authored canonical entities) is the cleanest of
the three. Candidate-vs-oracle cosine is **0.970**, essentially identical to the
**0.973** self-consistency ceiling (haiku-4-5 vs itself) — haiku-5-5 is
indistinguishable from the oracle's own resampling noise. Per locale: es 0.99,
fr 0.99, ar 0.93 (Arabic sits ~0.92 oracle-vs-itself too — voyage embedding
variance on Arabic, not a model gap). **Number preservation 100%** for both
models across all 12 field×locale translations, and **0 JSON parse failures**.
8.2× cheaper.

Note: a first pass reported 33% number-preservation on haiku-5-5 — an artifact
of a literal substring check that penalised *correct* localization (English
`12,400` → es `12.400`, fr `12 400`, ar `١٢٬٤٠٠`). After normalising separators
and Eastern-Arabic numerals the figure is 100%/100%: haiku-5-5 wasn't dropping
numbers, it was localising their formatting.

## Narrative — BLOCKED on sonnet-5-5 (forced `tool_choice` removed)

The `narrative` role (ar situation-analysis prose generation) is the provider
behind every situation/analysis component. The eval isolated the **generation**
half — the only thing the swap changes; RAG retrieval uses the unchanged
embedding model — by running the production `run_bullet_component_from_rag` over
the real `_HAZARDS_SPEC` / `_ACCESS_SPEC` on a prod-shaped `RAGContext` built
from real eval-report chunks (`narrative_eval.py`).

Result: **oracle (sonnet-4-6) generated both components fine; candidate
(sonnet-5-5) produced 0 tokens and 2 empty components** — every call returned:

```
400 invalid_request_error — tool_choice: type "tool" and "any" are not supported for this model
```

Claude Sonnet 5.5, Opus 5.5 and the Fable 5.x family **removed forced
`tool_choice`**. `complete_structured` sends `tool_choice={"type":"tool",…}`
unconditionally, so it breaks on every one of those models. Haiku 5.5 is *not*
in that set, which is why datapoints/vision/translate were unaffected.

The failure is **silent**: `run_bullet_component_from_rag` catches the 400 and
returns an empty component, so a sonnet-5-5 run yields an all-empty analysis, the
`all_empty` guard skips the upsert, and the dashboard silently stops getting new
situation analyses — no error, no page.

**Resolution (this PR, ticket 2008):** `complete_structured` now chooses
`tool_choice` by model. Models that reject forced tool use (sonnet-5-5,
opus-5-5, fable/mythos 5.x) get `{"type":"auto","disable_parallel_tool_use":true}`
plus a system block instructing the model to call the tool exactly once;
every other model (haiku, sonnet-4-6, 4.x) keeps the forced tool_choice
unchanged.

The conditional gate matters: a first attempt used **unconditional** `auto` and
**regressed the haiku extraction paths** — datapoints domain-call failures jumped
from ~11% (forced) to ~58% (bare auto) on haiku-4-5, because without forcing the
model doesn't reliably emit the tool for the terse extraction schemas. Keeping
haiku on forced (and adding the "call the tool" instruction on the auto branch)
restores it: the same 2-report datapoints run drops to 1 failure on haiku-4-5 and
0 on haiku-5-5, zero truncations. (`strict:true` was also tried and rejected —
Anthropic strict mode forbids `minimum`/`maximum` on number fields, which the
Pydantic schemas carry via `Field(ge=…, le=…)`.)

Verified after the fix: sonnet-5-5 narrative generates both components (0 empty),
candidate-vs-oracle cosine **0.950** (hazards 0.959, access 0.941), ~1.3× cheaper;
haiku datapoints unchanged. `pytest` green (2789 passed).

Hardening: `run_bullet_component_from_rag` now re-raises `anthropic.APIError`
instead of swallowing it as an empty component, so a provider outage surfaces
(loud ERROR, caught at the country level → skip + retry) rather than being
misread as "empty RAG / no data."

## Gate 3 (truncation) — not observed

- `_identify_publisher` (`max_tokens=200`, the call C-1816's gate-3 note flagged)
  ran **clean on haiku-5-5 across all 6 reports** — 0 truncations.
- The 6-domain calls (`max_tokens=4096`) — 0 truncations on either model.
- Vision (`max_tokens=2048`) truncated **1 of 24 figures on haiku-5-5 — and also
  1 of 24 on haiku-4-5** (and on haiku-4-5-vs-itself). Equal across models ⇒
  content-driven (a dense figure whose legitimate transcription exceeds 2048
  output tokens), not Haiku 5.5 thinking consuming the budget.

Gate 3 remains a valid *theoretical* risk (Haiku 5.5 defaults thinking on at
`medium` effort, and `complete_structured` sends no `effort`), but this corpus
did not surface it. The dev watch day remains the right place to confirm on live
traffic; if truncation ever appears, the fix is to disable thinking on the
Anthropic structured path for Haiku 5.5 (valid at effort ≤ `high`).

## Cost

Per full-corpus run (6 reports): datapoints haiku-4-5 **$0.183** → haiku-5-5
**$0.016** (11.8×); vision haiku-4-5 **$0.152** → haiku-5-5 **$0.016** (9.5×).
~90% cheaper on both roles. (Input not separated into cache reads, so a slight
overestimate — consistent across the comparison.)

## Caveats

- Oracle = incumbent model, not ground truth: this is a non-regression signal,
  not an accuracy measurement.
- n=6 Sudan reports; figure-count variance is high, so treat per-report figures
  as indicative.
- One run per arm (plus the one baseline run). The baseline establishes the
  noise floor but a multi-run mean would tighten the datapoints numbers.
- Vision truncation/JSON-shape failures excluded from the cosine (scored only on
  pairs where both models returned a valid transcription: 20/24).
