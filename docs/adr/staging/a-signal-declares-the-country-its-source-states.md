---
status: staging
date: 2026-12-22
---

# A Signal declares the country its source states

ACLED gives each event a country, a state and a district alongside its
coordinate. The pipeline used to send only the coordinate. clear-api then
parented the Signal's level-4 point to whichever admin polygon contained it,
with no tolerance. A point 43 metres on the wrong side of a border was
therefore filed under the neighbouring country.

That is what happened to an air strike at Adikong, in El Geneina, West
Darfur. ACLED and OpenStreetMap both call it Sudan. Our polygons put it 43 m
outside Sudan and inside Chad, so the Signal was filed under Chad. clear-api
now snaps such a coordinate into the country the caller declares (clear-api
ADR-0029). It can only do that if the caller says which country that is.

Ticket: [clear #2236](https://www.exponential.im/w/clear/products/clear/tickets/2236).

## The decision

`build_acled_signal_input` sends `countryLocationId` next to `lat`/`lng`,
resolved from ACLED's own `country` field by `resolve_country_only_location`.

## The rules

- **Only where there is a coordinate.** The field goes with `lat`/`lng`. An
  event with no coordinate creates no point, so there is nothing to snap.
- **Only a country we know.** `resolve_country_only_location` returns the
  admin-0 location id for a name it recognises. An unrecognised name is left
  out and logged, rather than guessed at. A wrong declared country would move
  a coordinate into the wrong country, which is worse than leaving it.
- **A clear-api that does not know the field still gets the Signal.**
  `_create_signal` catches graphql-js's refusal of an unknown input field,
  drops `countryLocationId`, retries once, and stops sending it until the
  process restarts. Without this, every ACLED create would fail against a
  clear-api older than #2236 — the same shape as the `relevance` fallback for
  #1612.
- **A clear-api outage does not stop the ingest.** The country lookup calls
  clear-api on a cold cache. The GX silver loop catches only `Quarantined`,
  so an unhandled failure there aborts the whole ACLED asset and writes
  nothing. A connection error or a GraphQL error is therefore
  logged, and the Signal keeps its coordinates with no declared country. A
  `ClearApiError` still propagates: it is a 4xx, which means the key or the
  configuration is wrong, and that must stay loud.
- **Only ACLED, for now.** It is the one drained Source confirmed to state a
  country. What Dataminr and Darfur24 give has not been checked. Each gets its
  own change once it has.

## What this does not do

- It does not change where a Signal is placed when its coordinate is well
  inside a country. The declared country only matters within 500 m of a
  border, which is clear-api's rule, not the pipeline's.
- It does not correct Signals already stored under the wrong country.
