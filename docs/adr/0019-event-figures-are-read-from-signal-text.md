---
status: accepted
date: 2026-12-08
---

# An event's figures come from its connectors or its signals' text, never imputed

## Context

An event carries three figures: `casualties`, `populationAffected` and
`populationDisplaced`. Until this decision they were filled three different
ways:

- **Displacement** came from the event rewrite LLM call: the largest count any
  signal's text gives, else null.
- **Casualties** came from each signal: the source's own field (ACLED
  `fatalities`, INSO killed, Dataminr's regex), else a regex over the text,
  else the 75th percentile of historical ACLED deaths for the signal's level-3
  type. The event summed them across its signals.
- **People affected** came from a regex over each signal's text, else the
  median population within 1 km of past ACLED events of that type. The event
  took the largest.

The historical values are imputed, not reported. The 1 km population is not a
count of affected people at all: clear-api already leaves these values out of
its impact priors. Summing casualties across signals also counted the same
deaths again for every report of one incident. ADR-0001 describes the tiers
that filled `populationAffected`; its decision (the dashboard's affected
figure comes from the datapoints pipeline, not from events) still holds.

## Decision

**An event's figures are reported numbers: a count a connector sent as a field,
else a count read from the signals' text by the event rewrite LLM call. Nothing
else fills them.**

- The rewrite prompt (`providers/prompts/rewrite.py`, `rewrite-v5`) returns
  `casualties`, `population_affected` and `population_displaced` in its
  structured output, mapped to `casualties`, `populationAffected` and
  `populationDisplaced`.
- **Connector data wins.** Casualties a connector sends as a field (ACLED
  `fatalities`, INSO `killed`, Dataminr's build-time regex) are **summed**
  across the event's signals: each such row is its own recorded incident. The
  rewrite's casualties are used only when no signal has a positive connector
  count. No connector sends people affected or displaced, so those come from
  the rewrite only.
- A figure read from the text is the **largest count one signal reports**,
  never a sum across signals: an event groups reports of one incident.
- Casualties count deaths only, except for INSO: see
  [INSO's casualties](staging/inso-casualties-add-up-killed-and-injured.md). People affected is a count the text gives as
  affected, impacted or in need, never the population of a place.
- A figure no signal reports stays **null** (ADR-0010, carried by ADR-0018).
  There is no historical per-event-type value and no constant.
- The prompt shows 500 characters of each signal's title and 2000 of its
  description, so a figure late in the text is read.
- After a successful rewrite, when a signal joins an event or on recompute, a
  figure neither a connector nor the text gives is cleared to null, including
  a historical estimate stored before this decision. Without a rewrite
  (unchanged members, or a failed call) the stored text figures stay;
  connector casualties are recomputed from the members either way.

## Consequences

- An event's figures are reported numbers or null, never estimates. More
  events have empty casualties and people affected.
- Text reports of one attack no longer add up its deaths. Two separate
  incidents grouped into one event from text alone report the larger toll,
  not the total; grouping, not this rule, keeps separate incidents apart.
- Connector counts still add up, as before. One incident recorded by two
  connectors (an ACLED row and an INSO incident) is counted twice.
- `acled_event_type_stats.json` and the code that read it are removed.
- Events filled before this change keep their imputed figures until a signal
  joins them or they are recomputed.
