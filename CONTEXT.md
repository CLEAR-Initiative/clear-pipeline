# CLEAR Context Pipeline

Builds the CLEAR knowledge base from humanitarian reports (ReliefWeb PDFs + manual uploads), extracting structured datapoints and rolling them up into aggregations and situation analyses.

## Language

### Population figures

The four headline population numbers are distinct concepts and must never be substituted for one another. From widest to narrowest circle: **Population Affected** ⊃ **People in Need** ⊃ **Casualties**, with **Population Displaced** cutting across.

**Population Affected**:
Everyone whose life the crisis touched — displaced, injured, bereaved, cut off from services, or stripped of home or livelihood. The widest circle.
_Avoid_: Casualties, victims, impacted population, people in need

**Casualties**:
People killed, injured, or missing as a direct result of the crisis. A small subset of Population Affected.
_Avoid_: Affected, losses, victims

**People in Need (PIN)**:
The population assessed as requiring humanitarian assistance. Narrower than Population Affected — being affected does not automatically make someone in need of assistance.
_Avoid_: Affected, beneficiaries, caseload

**Population Displaced**:
People forced from their homes. Cuts across the other three rather than nesting cleanly inside them.
_Avoid_: Refugees (a specific legal status — a displaced person who crossed an international border), IDPs (a displaced person who did not)

### Severity

A 1-5 signal/event magnitude. It is **nullable**: `null` means *unknown* (the source gave none), which is NOT the scale floor. Unknown values stay null — we never invent a default (no `?? 1`, `?? 3`, or per-source floor). Event severity is the max of the signals that have one; null-severity signals still belong to the event but aren't counted. See [ADR-0018](docs/adr/0018-unknown-values-stay-null-event-severity-is-the-max.md) for how null severity is treated in the event severity, range filters, alert matching, and sorting.

### Relevance

A 0-1 score of how likely a Signal reports a real humanitarian occurrence: Jev's `1 - P("none")` over the glide distribution (`providers/jev.py`). The drain's classify step computes it for every Signal it processes, whatever the source; below `settings.relevance_threshold` the Signal is not grouped. The drain stores it on the Signal with its mark (`markSignalsProcessed`), below the threshold too. A Signal the drain never classified keeps a **null** relevance (unknown, never 0). For a source with its own classifier (INSO's shared prompt gives 1.0 or 0.0), that answer stays in the source's gold table; the stored relevance is Jev's, the one that decided grouping.
_Avoid_: confidence (Jev's score for one type), usefulness (a later score built on it)

### Reports and incidents

**Report**:
One published document (a ReliefWeb PDF or a manual upload). **Analytical, not an incident log**: it states figures already aggregated at source over a scope — "1,000 affected in Kordofan between X and Y across ~100 incidents". The unit of ingestion and of provenance, never the unit of what happened.
_Avoid_: Source (reserve for the dashboard's citation list), document, article

**Figure Scope**:
The `(location, admin_level, time range, event type set)` a reported figure covers. The load-bearing concept for aggregation: a figure scoped to Kordofan belongs to Kordofan's bucket, regardless of which other places the Report happens to mention. Distinct from the Report's mentioned locations, which include context and passing references.
_Avoid_: Location (ambiguous — a Report has many; a figure has one scope), coverage

**Incident**:
One real-world occurrence. Reports count them ("across ~100 incidents") but do not break figures down by them, so an Incident is **not** a unit this pipeline can extract, aggregate, or deduplicate at. Deduplication happens at Figure Scope instead.
_Avoid_: using it as a synonym for the dedup key — that is Figure Scope

**Event Type**:
The category of an Incident (conflict, flood, disease outbreak), canonicalised through the `disaster_types` glide-code taxonomy. A classification, never a thing that happened — "flood" is an Event Type; "the July flood in El Fasher" is an Incident.
_Avoid_: Event, disaster, hazard (reserve Hazard for the forward-looking risk component)

**Event**:
Ambiguous across the CLEAR system — avoid it unqualified. In the alerts/signals system it is a ranked, clustered record built from **event-driven** sources (ACLED, GDACS, Dataminr), carrying its own `populationAffected`. That is a different population, measured a different way, over event types that may not correspond to those an analytical Report covers. It has no counterpart in this pipeline: Reports give totals over a Figure Scope, not per-event records. The two are not comparable today — see `docs/adr/0001-affected-extracted-not-sourced-from-events.md`.
_Avoid_: using bare "event" in any field name, prompt, or dashboard label

**Placement**:
The text locator's answer (`locate_in_country` returns a `Placement`, not a bare location id): where a signal was placed and how, in one value. It carries the resolved location (or none); how it was placed (`PlacedBy` — a **Place alias hit**, an L4 point, a district the post names, the area the model chose, the country, or none); the admin area it was placed in; each **Geocode miss** (name, Arabic spelling, area, reason); and, when the caller asked for a plan rather than a write (the place-name backfill), the landmark the locator would create, as data. The drain and the backfill read the placement directly: no caller opens an ambient miss collector, and the backfill no longer patches the locator's module. See C-1636. `place_signal` (`defs/signals/placement.py`, V6) returns one too, with two more parts: its **Other sites**, and the Location challenge to file, if any. It adds `PlacedBy.SOURCE_KEPT`: the signal stays at its **Source coordinates**.
_Avoid_: returning a bare location id (the knowledge then leaks through side channels)

**place_signal**:
The one function that selects the location of a signal, for every source (D-0282). The input selects the path, not the source. With **Source coordinates**: the **Named places** prompt only, and the area is the one that holds the coordinates (D-0290). Each name the text gives is a **Candidate**: an exact gazetteer match in the source's state, then any match inside the source's district (a fuzzy match counts only there, D-0285), then an exact match elsewhere in the country. The nearest candidate in the state is the **Primary location** (D-0286); one in another state keeps the coordinates and proposes a Location challenge (D-0283). Without coordinates: `locate_in_country`, then the named places for each post. Lookups run as a plan; points are created at the end. With coordinates, an outage keeps them (D-0263); a country-only alert stays at its country; a push feed's text-only signal is held. No rule that selects a location lives outside it (D-0276). The drain uses it for each signal of a country in `placement_flow_country_codes` (empty: off, D-0291): a signal with **Source coordinates** in `_place_in_flow`, a text-only one through its connector (`locate_from_text`), and writes the primary location, the **Other sites**, the misses and the challenge, in that order. The place-name backfill uses it for one named signal (`plan --signal-id`).
_Avoid_: a second entry point per source (the source would still select the flow)

**Source coordinates**:
The point a source sends with a signal (Dataminr, ACLED, GDACS, IDMC). In the drain it is the level-4 location `createSignal` made from them. Evidence for which named place to keep, not the answer: the text place in the same state wins.
_Avoid_: source location (the CLEAR location id, not the point)

**Candidate** (of a signal):
One possible location for a signal: a point, a place alias or a **District record** found for one name the text gives, with its evidence (exact or fuzzy, its state, its distance from the **Source coordinates**). `place_signal` selects among candidates.
_Avoid_: hit (one gazetteer answer, before the rules), match

**Primary location**:
The one location of a signal: `locationId` in clear-api, or for displacement the origin, else the destination. Grouping keys on its district and reads nothing else.
_Avoid_: main site, first pin

**Other sites**:
The other resolved places a signal's text names, beside its **Primary location**: in the source's state (with **Source coordinates**) or in the state of the location (text only). Stored in clear-api's `signal_sites` (`setSignalOtherSites`, clear-api ADR-0025); a map shows a marker for each. Grouping does not read them. A place in another state is not an other site.
_Avoid_: secondary locations, impact sites (the role of a site is a later decision, #1657)

**District record**:
A GeoNames record for an admin area below the state (class A, `ADM2` or `ADM3`). Its point is the centre of the district, not the town of the same name. It gives the district and no point (D-0288): with **Source coordinates** it never moves the signal (it is coarser), and in another state it still proposes a Location challenge. clear-api's gazetteer gives a town before a district record of the same name.
_Avoid_: district point

**District's town**:
A town that carries the name of the district that holds it (Al Kurmuk town in Al Kurmuk district, Nyala in Nyala): a GeoNames town, or a town seeded as a place alias (clear #1709). A post can name the town, or name the district with the same word. `place_signal` reads it as the district, not as a point, in two cases (#1718). With **Source coordinates** in that district and more than 10 km from the town, when the text also names a place no lookup found ("Battles in Bleng", Al Kurmuk) or marks the name as a locality: the signal stays at its coordinates. Without source coordinates, when the text marks the name as a locality ("Geisan Locality", "محلية الخوي") and nowhere as a town: the signal goes to the district, with no point, and the town is not one of its **Other sites**. A bare name, or one marked as a town ("مدينة فوربرنقا"), is the town.
_Avoid_: district seat (the seat can have another name: Sheikan's is El Obeid)

**Geocode miss**:
A place name that the text locator (`locate_in_country`) could not place inside the area the model chose: no lookup tier found a point inside the area, or the L4 promote gave no location. The drain records each miss in clear-api's unresolved place-name queue (`recordUnresolvedPlaceName`) with the signal id, the name, its Arabic spelling, the area and a reason: `NO_MATCH`, or `OUTSIDE_AREA` when the name exists elsewhere in the country. Not a miss: a failed lookup (an outage proves nothing), an area with no geometry, and an **Area name**. See clear-api ADR-0019.
_Avoid_: failed geocode (an outage is not a miss)

**Named places** (of a post):
Every specific place a post names as a site of what it reports, from a separate model call (`named_places`, prompt `place-names-v1`). `place_signal` asks for them for every post, and keeps a name only when the text gives it: its words, up to spelling and a leading article, or for Arabic text the post's own Arabic spelling. The location prompt gives one `place_name` and is left unchanged: its wording is fragile. The locator tries the answer's own name first, then the other named places, and only when the model placed the post in a state: a name must geocode inside that state. The first hit places the signal; each name that does not is a **Geocode miss**. An **Area name** is not tried.

**Area name**:
A name that no point stands for: the country's or a state's own name, a region phrase ("South Blue Nile", "N. Kordofan", "Darfur", "وسط دارفور"), or a natural feature (a river, a plain, a mountain range). The locator gives it no point, whether it is the name the location answer is based on or another named place: the signal stays at the area the model chose. Three checks find one. The name itself (`_names_a_place`). The gazetteer's match: a state, a region or a mountain range by its GeoNames feature code (`_AREA_FEATURE_CODES`); an exact one ends the lookup. A LocationIQ result whose address names only a state or a country. And, for a match that is not a town, the gazetteer's exact match for the name in the whole country: the lookup inside an area never sees a range or a region itself, so "Jabal Marrah" inside a district answers with the district "Gharb Jabal Marrah" or a volcano entry, which only share the name. GeoNames and LocationIQ give each such area a centre point, and a signal promoted to it lands in whatever district holds that centre. A district is not an area name: its point lies inside the district it names (but see **District record**: `place_signal` keeps the district, not that point). A town is not one either, whatever its name reads like: "Khartoum North" is a city, and the name check asks the gazetteer for an exact town of that name before it refuses a region phrase.
_Avoid_: region (one kind of area name)

**Place alias hit**:
A gazetteer answer that came from one of clear-api's place aliases (`source: ALIAS`, with a `locationId`), not from GeoNames. A person mapped the spelling to a CLEAR location, so the locator uses that location as it is: no L4 promote, and no Latin-name check on an Arabic hit. The area check still applies. A landmark name (a facility) takes only an alias hit from the gazetteer; GeoNames answers those with the nearest town. See clear-api ADR-0019.

### Aggregation

**Additive Count**:
A field whose values sum across reports, deduplicated by (event, location, date bucket). Applies to things that genuinely accumulate — `killed`, `new_displacements`, `funding_received`.
_Avoid_: Sum, total

**Latest State**:
A field representing a stock measured at a point in time, where the most recently published report wins rather than summing. Applies to `idp_stock`, `PIN`, `IPC phase`.
_Avoid_: Current, snapshot

**Max (Upper-Bound)**:
A field where the largest quality-adjusted value across reports wins. Used where reports observe overlapping populations and summing would double-count, but a stock reading understates. Applies to `population_affected`.
_Avoid_: Peak, highest

**Quality Envelope**:
The per-field provenance wrapper on every extracted numeric — `{ value, unit, confidence, source_quote, chunk_index, page_number, value_low/value_high (magnitude range, always finite — ADR-0007), qualifier (per-figure bias direction: exact/at_least/at_most/approx — ADR-0007), measure_type (stock_as_of/period_flow/cumulative_to_date — ADR-0007), basis_period_start/basis_period_end (the figure's own period when stated distinctly — ADR-0007), scope_location_name/scope_location_id (Figure Scope), source_name/source_id (source attribution, ADR-0004), credibility (per-figure credibility overrides, ADR-0004 §4) }`. `value` stays the headline point (`value_low`/`value_high` default to it for an exact figure); `confidence` is the Directness credibility criterion; the other credibility criteria + source reliability combine into the read-time **data_quality** score (ADR-0005).
_Avoid_: Metadata, provenance blob

### Situation analysis

**Situation Analysis**:
A per-country, per-year snapshot combining deterministic headline numbers with LLM-generated narrative, written as one bitemporal row per country and consumed by the dashboard.
_Avoid_: Report, summary, briefing

**SAF Sector**:
One of the six NRC Sector Analysis Framework sectors: education, food security, health, shelter, WASH, protection. A fixed taxonomy — not an open list.
_Avoid_: Cluster (the OCHA coordination concept, which is a different taxonomy)

### Tasks and Workers

**Task**:
One unit of work of a named kind about one subject, kept by clear-api in its generic Task
queue (clear-api ADR-0010; vocabulary owned by clear-api's CONTEXT.md). This pipeline is a
**Task Worker** on that queue, not its owner.
_Avoid_: job, request, drain item

**Task Worker**:
The `drain_tasks` asset acting on clear-api's Worker protocol — claim, heartbeat, complete,
fail — as the `worker` service user. A new kind of work is a **handler** registered by kind.
_Avoid_: agent, bot, enricher

**Handler**:
The function that turns one claimed Task into a `TaskOutcome` (raw result, and usage if it
ran a model). Handlers never write to clear-api themselves; the Worker loop does. None is
registered today (see **ImpactPrior**).
_Avoid_: processor, job runner

**ImpactPrior**:
What has typically happened before given a hazard type and a country, with its evidence
basis (vocabulary owned by clear-api's CONTEXT.md). No longer this pipeline's concern: its
`event.impact_prior.clear` handler — the first **Handler** — was retired on 2026-10-08,
because clear-api now computes the ImpactPrior from accepted history and the web Worker (a
Claude routine) proposes individual cases for analysts to accept. The generic **Task
Worker** stays for future kinds.
_Avoid_: precedent, history, prior events

### Storage

**Lake**:
The pipeline's S3 bucket: blobs, JSON objects and Iceberg tables. The Iceberg warehouse defaults to a prefix of the bucket, so Iceberg tables are part of the Lake.
_Avoid_: "lake" for the blobs and JSON alone
