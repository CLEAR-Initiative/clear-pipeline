# Router-gate precision — reliefweb_gx signals (ticket 2020)

## Problem

reliefweb_gx surfaces analytical sitreps, appeals, activity reports and
chronologies as signals. The event gate (`defs/gx_pipeline/factory.py`
`_reconcile`) kept every `occurrence=true` row and never consulted `analysis`,
and the Jev occurrence instruction scored organisational/response activities and
historical timelines as discrete occurrences.

## Fix

- **Gate:** signal = `occurrence AND NOT analysis` (`_signal_keep`). Jev still
  emits both independent labels; the context branch still reads analysis rows.
- **Occurrence instruction** (`providers/jev.py` `_OCCURRENCE_INSTRUCTIONS`, kept
  in sync with the LLM backstop `providers/router.py` `_ROUTER_SYSTEM`, version
  bumped to `router-occ-analysis-v2`): a discrete occurrence must affect the
  affected population; responder/organisational activities (workshops, trainings,
  meetings, appeal launches, assessments, distributions) and prior-period
  chronologies are NOT occurrences.

## Results

### Labelled eval (`eval.py`, this directory)

| gate | precision | recall |
|---|---|---|
| OLD (`occurrence`) | 0.67 | 1.00 |
| NEW (`occ ∧ ¬analysis`) + current occurrence instruction | 0.80 | 1.00 |
| NEW + tightened occurrence instruction | **1.00** | **1.00** |

Both changes are needed: the gate removes analytical/cumulative/chronology
content; the occurrence carve-out removes responder activities the gate can't
catch (a workshop scores low analysis, so `¬analysis` alone keeps it). All 4
genuine incidents (flood, attack, outbreak, aid-worker killing) are kept.

### Real corpus (157 reliefweb signals in the local DB, re-routed through the fix)

- OLD gate: all **157** are signals (every row `occurrence=true`); 109 (72%) are
  "both" (`occurrence ∧ analysis`).
- NEW gate (tightened): keeps **8 (5%)**, drops **149 (95%)** — 0 routing errors.
- The 8 kept are genuine incidents: Sudan FaSER displacement alerts (×3), an
  Afghanistan flood DREF update, and "Attacks on Health Care in Sudan" segments.
- The 10 most-recent signals (WHO Afghanistan sitreps, IFRC Sudan appeal
  segments) are all dropped.

## Caveats

- "Genuine" here is the router's judgement, not human-verified ground truth; the
  8 kept were eyeballed as incident-like, but a human spot-check is advised.
- The 95% drop is an aggressive, deliberate precision-over-recall trade: a real
  incident buried in an analytical "both" segment can be dropped. Spot-check a
  sample of dropped rows before activating on prod.
- Single Jev run (nondeterministic); numbers wobble slightly.

## Rollout

- The **Signal filters** — `_reconcile` and `_push` gating on `occurrence ∧ ¬analysis`
  (`routeAnalysis` is now persisted to gold so the push path enforces the same rule
  on pending rows) — take effect only where `ROUTER_GATE_ACTIVE=true`.
- The **classification change** (tightened occurrence instruction + `_ROUTER_PROMPT_VERSION`
  v2) is **not** flag-gated: it applies on deploy, via `classify_text` at document
  absorb. It changes only the *occurrence* label (the analysis prompt is unchanged),
  so analysis-worthy chunks still reach the context branch; the one new shadow-mode
  effect is that a genuinely-NEITHER chunk (no occurrence, no analysis — e.g. a bare
  workshop blurb) is dropped before fan-out. **Existing cached reports are NOT force
  re-extracted** to pick up the new labels: reliefweb segment IDs are positional
  (`report_id#s<index>`), so re-segmenting an already-pushed report would renumber
  segments and churn signal identity (there is no ReliefWeb update hook to reconcile).
  The gate's `occ ∧ ¬analysis` on the STORED labels already removes the bulk (~72% are
  "both"); cached occurrence-only responder activities refresh only as reports
  naturally re-ingest. A reconciled re-label with stable segment IDs is a follow-up.
- Routing-policy change adjacent to D-0304 — needs Cyril's review and an accepted
  Decision before prod. dev-first; spot-check dropped rows for recall.
