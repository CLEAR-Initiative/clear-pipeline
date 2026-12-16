# Medallion pipeline implementation: architecture and sources wired in

Documents what got built in `defs/gx_pipeline/` — a generic bronze → silver →
gold factory, GX-gated at every promotion. Dataminr, ACLED, Darfur24, and
IDMC are wired in (§3). IDMC also syncs in-place revisions and
supersession retractions to clear-api (§3, §5.4). IDMC-native event grouping
is still undesigned. ("Medallion" names the layering
pattern; the package and class names below describe what the code is
instead of which pattern built it — see §3.) Companion to the per-source
projected-pipeline docs (`data-quality-dataminr-pipeline-map.md`, `-acled-`,
`-darfur24-`), which describe the *target*; this doc describes what's
actually running.

## 1. Scope

Implements the bronze/silver/gold layers and the incremental push to
clear-api for Dataminr, ACLED, Darfur24, and IDMC, built as a **generic
factory** so each source is additive, not copy-paste — see §3 for the
recipe and IDMC's revision/supersession hooks. Nothing
here writes to clear-api until the final push step — bronze, silver, and
gold are all S3 artifacts.

Not covered: per-source quality-rule thresholds, aggregations for
ontology-new business objects, and integration tests against real
S3/clear-api — those stay open per the per-source mapping docs.

## 2. Package layout

```
src/clear_pipeline/defs/gx_pipeline/
├── sources.py    # GXSource protocol + per-source adapters (ONLY per-source code)
├── factory.py    # build_gx_source_assets(source) -> 9 assets + 6 GX checks + 1 job
├── gx_utils.py   # Great Expectations Core helper, fully source-agnostic
├── iceberg_events.py   # gold events, SCD2 (§6) — technology-specific, not pattern-named
├── iceberg_signals.py  # gold signals, Type-1 upsert (§6)
└── assets.py     # loops GX_SOURCES -> module globals, for Dagster auto-discovery
src/clear_pipeline/defs/iceberg_catalog.py  # shared PyIceberg catalog and table helpers for every Iceberg table
```

The package/class names are deliberately source-generic and pattern-neutral
— they say what each piece *is* (a GX-gated source, a factory that builds
its assets), not that it happens to implement a bronze/silver/gold
medallion layering internally. That layering is real and worth naming when
*describing* the architecture (this doc does, freely) — it just isn't the
right vocabulary for the code's own identity, the way naming a class
`CQRSHandler` would leak an implementation pattern into an interface that
should just say what it handles.

Mirrors `defs/signals/`'s existing `connectors.py` + `factory.py` +
`assets.py` split deliberately, so the pattern is already familiar to
anyone who's touched the production ingest path.

**Isolated from `defs/signals/`**: this stands up the Dagster-native target
architecture alongside today's production path (`createSignal` at poll
time), not a replacement for it yet.

### The asset chain, per source

```mermaid
flowchart LR
    Bronze["&lt;source&gt;_bronze<br/>raw record -> S3"] -->|"bronze_shape<br/>BLOCKING"| Silver["&lt;source&gt;_silver<br/>normalize, no clear-api write"]
    Silver -->|"silver_completeness<br/>BLOCKING"| Reconcile["&lt;source&gt;_reconcile<br/>supersession vs whole gold table<br/>(pass-through without group hooks)"]
    Reconcile --> Classify["&lt;source&gt;_classify<br/>relevance + type"]
    Classify -->|"classify_populated<br/>observational"| Geo["&lt;source&gt;_geo<br/>heuristic district key"]
    Geo -->|"geo_resolution_rate<br/>observational"| Temporal["&lt;source&gt;_temporal<br/>new-vs-merged vs active window"]
    Temporal -->|"temporal_match_ratio<br/>observational"| Match["&lt;source&gt;_match<br/>create-or-merge, in-memory"]
    Match --> Gold["&lt;source&gt;_gold<br/>write signals + events tables"]
    Gold -->|"gold_integrity<br/>BLOCKING"| Push["&lt;source&gt;_push<br/>create / update / probe vs pushedState -> clear-api"]
```

Solid arrows are the data path (each asset's output feeds the next via
`ins=`/`AssetIn`, §7); the check labels ride alongside as `@dg.asset_check`s
on the asset each one gates, not separate nodes in the actual graph.

Each layer's GX check:

| Asset | Check | Blocking? |
|---|---|---|
| `bronze` | shape: id + timestamp present, non-empty batch | Yes |
| `silver` | completeness (title/description), severity range, coord range | Yes |
| `classify` | relevance populated | No — observational |
| `geo` | district-resolution rate | No — observational |
| `temporal` | match-outcome in `{new_event, merged}` | No — observational |
| `gold` | severity range, referential integrity (`eventId` present) | Yes |

Blocking checks halt the next promotion on a suite-level failure past a
configurable threshold (`gx_utils.BLOCK_THRESHOLD`, default 0.5); below
threshold, they warn and the batch proceeds. Per-record failures are
isolated inside each asset (a `try/except` per record), matching the
production ingest's existing failure policy.

## 3. Adding a new source

`GXSource` adapters call each source's `providers/<source>.py` module
directly — **no import from `defs/signals` at all**, not even the
production connector classes. This was a deliberate correction, not the
original shape: the first version had each adapter wrap its matching
`defs/signals/connectors.py` connector by composition. Checking what those
connector classes actually contained showed every method the adapter used
was a one-line passthrough to `providers/<source>.py` — no logic worth
reusing lived in `defs/signals/connectors.py` itself, it exists there only
to satisfy the *production drain's* protocol (`project`/
`to_content_update_input`, which this package never calls). Repointing to
`providers/` directly is byte-identical behavior with one upside: this
package now has zero import dependency on `defs/signals/`, so deleting
`defs/signals/` later (once this package fully replaces the production
poll -> drain path) requires no change here at all.

```mermaid
flowchart TB
    subgraph Providers["providers/&lt;source&gt;.py — shared with production, unchanged"]
        PD["providers/dataminr.py<br/>fetch_signals, get/set_last_synced"]
        PA["providers/acled.py<br/>(same shape)"]
    end

    subgraph GX["defs/gx_pipeline/sources.py"]
        Proto["GXSource protocol<br/>poll, external_id, published_at, raw_bytes,<br/>parse, api_source_id, last_synced,<br/>set_watermark, + to_silver_input()"]
        DMS["DataminrGXSource<br/>calls providers/dataminr.py directly<br/>to_silver_input = build_signal_input(promote=False)"]
        AMS["ACLEDGXSource<br/>not yet written — same recipe"]
        Reg["GX_SOURCES registry"]
    end

    PD -->|called directly| DMS
    PA -.->|would be called directly| AMS
    DMS -->|implements| Proto
    AMS -.->|would implement| Proto
    DMS --> Reg
    AMS -.-> Reg
    Reg --> Factory["factory.py::build_gx_source_assets(source)<br/>— reads only, never changes"]
```

ACLED and Darfur24 are both built now (`ACLEDGXSource`, `Darfur24GXSource`
in `sources.py`) — the diagram above is what it looked like mid-build, kept
as the illustration of the general recipe:

1. In `sources.py`, write a small adapter class that calls the source's
   `providers/<source>.py` module directly for everything bronze already
   needs (`poll`, `external_id`, `published_at`, `raw_bytes`, `parse`,
   `api_source_id`, `last_synced`, `set_watermark`), plus **one new
   method**, `to_silver_input(record, source_id) -> dict`, a pure
   transform with no clear-api write.
2. Register the adapter in `GX_SOURCES`.
3. Nothing else changes — `factory.py` and `assets.py` are source-agnostic.

ACLED needed the `promote: bool = False` passthrough added to
`build_acled_signal_input` (§4's fix, mirrored). Darfur24 didn't — it
never calls the geoparser at all (news articles carry no coordinates to
enrich from), so `build_darfur24_signal_input` needed no change.
`Darfur24GXSource` is the one adapter that isn't `frozen`: it caches the
resolved country L0 location id on first use, the same reasoning
production's `Darfur24Connector._resolve_location_id` already used.

**IDMC is registered (`IDMCGXSource`) and is the only ingest path for IDU
rows.** Production's `IDMCConnector` no longer polls (`polled=False`). It is
`drained=True`: gx downloads the feed, writes the bronze blob and creates the
signal, and the drain projects that blob (`IDMCConnector.project`) and groups
the `NEW` signal into a clear-api Event with the same district+type
`group_signal` every other source uses. The gx-side
classify/geo/temporal/match chain still runs on IDMC for QA. Its gold
*events* table is the stubbed Iceberg sandbox (§6), so the real IDMC Events
come from the drain, not from gx.

**Revisions and retractions reach clear-api.** IDU revises rows in place (same
`idu_id`, new content). `IDMCGXSource` defines two optional hook pairs that
`factory.py` probes with `getattr`, outside the `GXSource` Protocol. Every
other source defines neither and stays create-only:

- `content_hash` / `content_update_input` (revision sync):
  - `_bronze` keys each blob per revision (`lake.raw_key(..., revision=)`).
    It skips a polled row only when gold holds the same hash **and**
    `pushedState` shows Postgres received it (`_already_synced`). Checking
    only one of them misses a revert after a failed push (h1 → h2, push
    fails → h1).
  - `_push` selects rows by `iceberg_signals.signals_to_sync`. Its `create`
    set is unpushed live rows. Its `update` set is rows whose `sync_state`
    (`"<contentHash>|<retracted>"`) differs from the stored `pushedState`.
    Its `probe` set is unpushed retracted rows, retracted in case a create
    landed unrecorded. Updates go through
    `update_signal_content(idmc.build_signal_content_update(...))`, keyed by
    `(sourceId, externalId)`. A create whose get-or-create returns an older
    or retracted row is followed by an update immediately. `ClearApiNotFound`
    on update is logged and never re-created.
  - `pushedAt` is still preserved across `_gold`'s Type-1 upsert. Re-push is
    driven by `pushedState`, not `pushedAt`, so a revised row is
    reconsidered without a create loop.
  - `mark_seen` stays a no-op on purpose: dedup is the bronze hash skip, and
    a seen-set would hide revisions (`fetch_idu_records` has none either).
  - clear-api's `updateSignalContent` sets `NEEDS_RECOMPUTE`. The drain then
    re-aggregates the events the signal is already linked to and never
    re-groups it. ADR 0011 covers why, and what goes wrong if a revision
    changes district or type.
- `group_member` / `resolve_group` (supersession, used by `<source>_reconcile` and the displacement flows silver; §5.4).

`grouping_key_drift` (a WARN-only check on `<source>_gold`, registered only
for sources with `content_hash`) flags revised rows whose district or type key
moved. Those links are kept. This check detects drift and does not fix it.

**On `defs/signals/`'s remaining dependency**: `factory.py` still imports
`defs/signals/lake.py` for generic S3 read/write/list helpers
(`s3_client`/`raw_key`/`write_raw`/`write_json`/`read_json`/`list_keys`).
That module has no source-specific or drain-specific logic — it's a shared
utility that happens to live inside `defs/signals/` as an accident of
where it was first written, not because this package needs anything
`defs/signals/`-specific from it. When `defs/signals/` is actually retired,
the fix is moving that one file to a `providers/`-level location (mirroring
where `providers/s3.py` already sits) and updating both this package's
import and production's own (`defs/signals/factory.py`, `stages.py`). Not
done now — it would mean touching production's import paths today for zero
behavior change, purely to pre-empt a retirement that hasn't happened yet.

## 4. Shared-code changes

Small, additive edits to code the production pipeline also uses — not
duplicated logic:

- **`providers/signal.py::build_signal_input`** gained a keyword-only
  `promote: bool = True` parameter, threaded to `enrich_with_geoparser`.
  Default preserves today's production behavior exactly; the medallion
  silver stage passes `promote=False`. See §5.1 for why this was necessary.
- **`defs/signals/lake.py`**:
  - `raw_key(..., layer: str = "raw")` — silver reuses the same
    day-partitioned key shape (`layer="silver"`), bronze unchanged.
  - New generic `write_json` / `read_json` / `list_keys` helpers for
    silver/gold's arbitrary-key JSON reads and writes (gold isn't
    date-partitioned like bronze/silver — it's keyed by signal/event id
    and rewritten in place as state changes).

## 5. Design decisions made during implementation

Two real gaps surfaced while building this that the projected-pipeline
docs hadn't fully resolved — both required a decision, not just naming.

### 5.1 Geoparser promotion was a hidden clear-api write

`build_signal_input` unconditionally called `enrich_with_geoparser` with
its default `promote=True`, which can create a real L4 landmark location
row in clear-api (`findOrCreateLandmarkL4`, a mutation) as a side effect of
what the projected-pipeline doc called a "no clear-api write" silver stage.
Reusing the function as-is would have silently broken that guarantee.

**Fix**: added the `promote` passthrough (§4) rather than duplicating
`build_signal_input`'s severity/casualties/description logic in the
medallion module. Silver still captures `geoparsedData` either way — only
the opportunistic location-row creation is skipped.

### 5.2 Admin-2 resolution needs a location that doesn't exist yet

Production's `resolve_signal_admin2` needs a location dict with
`id`/`level`/`ancestorIds` — which only exists **after** `createSignal` has
run server-side PostGIS resolution. Since silver/geo/temporal/match all
happen before any clear-api write, there is no authoritative admin-2 to
cluster on at that point.

**Decision** (first-pass, flagged in `factory.py`'s docstring with its
upgrade path):

- **Pre-push clustering** (`<source>_geo`) uses a heuristic: the second
  comma-segment of the geoparser's `display_name` (e.g. "El Fasher, North
  Darfur, Sudan" → "North Darfur"). Approximate, not authoritative.
- **The real `Event.locationId`** is resolved in `<source>_push`, right
  after each signal's `createSignal` call returns a real, PostGIS-resolved
  location — using the exact same `resolve_signal_admin2` production
  already relies on.

Upgrade path: once a read-only admin-2-from-coordinates lookup exists
outside clear-api, swap it into the geo stage and drop the heuristic.

```mermaid
sequenceDiagram
    participant Geo as &lt;source&gt;_geo
    participant Match as &lt;source&gt;_match
    participant Gold as &lt;source&gt;_gold (Iceberg)
    participant Push as &lt;source&gt;_push
    participant API as clear-api

    Note over Geo: districtKey = display_name.split(",")[1]<br/>(heuristic — no clear-api call)
    Geo->>Match: cluster candidates by (districtKey, eventType)
    Match->>Gold: write gold event, districtKey still heuristic
    Note over Gold: gold rows sit with pushedAt = null<br/>until a push run picks them up
    Push->>API: createSignal(signalInput) per unpushed row
    API-->>Push: real, PostGIS-resolved location
    Note over Push: resolve_signal_admin2(createSignal result)<br/>— the SAME function production uses
    Push->>API: createEvent / updateEvent with the AUTHORITATIVE locationId
```

The heuristic only ever decides *which signals cluster together* before a
push exists to check against; the value that actually lands on the `Event`
row is always the real one, resolved the same way production resolves it
today.

### 5.3 Other documented simplifications

- **No LLM rewrite of merged event title/description.** Bootstrap only:
  first signal's title/description on create, latest signal's on merge.
  Upgrade path: call an equivalent rewrite once the gold event shape is
  stable and worth the LLM cost.
- **Single-writer S3 read-modify-write**, no cross-run locking (production
  wraps its equivalent step in `redis_lock`). Fine for one Dagster run at a
  time; add a lock if this ever runs concurrently.

### 5.4 `<source>_reconcile`: supersession across the whole gold table

IDMC's IDU feed can carry several role-tagged rows per `event_id`
(analyst-reviewed `"Recommended figure"` vs. corroborating
`"Triangulation"`). No other source has this shape. Rules
(`providers/idmc.py::resolve_group`):

IDMC's own rule (IDU API schema, « Prioritization of figures » and the
Triangulation paragraphs), one function for Signals and displacement flows:

- Any Recommended figure in the group: every Recommended figure is kept and
  every other row is retracted.
- No Recommended figure: rows of the same place (`locations_coordinates`,
  `locations_type`) keep only the latest `created_at` (ties: the greatest
  `externalId` compared as text, the same row on every run); rows of different places are all kept.
- A row with an empty or other role counts as Triangulation.
- A row with no `event_id` is a group of its own and is kept.

The verdict depends on the whole group, **including rows earlier polls already
wrote to gold**. A batch-only filter inside `_silver` would treat a row
superseded by a later poll as final. It also could not reverse a
retraction.

`<source>_reconcile` sits between `_silver` and `_classify`. A retracted row
must never reach `_match`, which would fold it into event totals. Steps:

1. `group_member` places each silver row in its group
   (`idmc:eventId:<event_id>`). Stored `rawData` is the only input, so polled
   and gold rows compare alike.
2. Every gold row in a touched group is loaded with
   `iceberg_signals.signals_in_groups`, retracted rows included. The freshly
   polled copy wins for rows on both sides.
3. `resolve_group` returns a verdict for every member. Verdicts are
   reversible when the group changes.
4. Gold rows whose `retracted` flag flips, or that are in this batch, are
   written back whole. `upsert_signals` replaces whole rows, so a sparse patch
   would blank columns. `_push` then sends the flip as an update or probe (§3).
5. Batch rows judged `retract` are dropped, not stored. They're absent from
   gold, so nothing downstream needs correcting.

The hooks are all-or-nothing (`_group_hooks`). Sources without them pass
through with `groupKey=None`, `retracted=False`. `_reconcile` shares the
`gx_<source>_gold` pool with `_gold`/`_push` because it read-modify-writes
gold (see `factory.py`'s docstring).

## 6. Gold persistence: Iceberg tables, not S3 JSON

Bronze and silver stay plain S3 JSON — raw and cleansed per-record blobs,
fine as write-once files. Gold is different: both its tables are Apache
Iceberg, but for opposite reasons, which is why gold is two tables and not
one:

| Gold table | Nature | SCD2? | Write path |
|---|---|---|---|
| `signals` | one row per signal, overwritten in place, no history kept. Most sources: written once, then `pushedAt` flips null → timestamp. **IDMC is a special case**: rows are also rewritten on each in-place revision and each supersession flip (`signalInput`, `retracted`), and `pushedState` tracks which revision clear-api holds (§3, §5.4) | No — Type-1 | `Table.upsert` keyed on `externalId` (`iceberg_signals.py`) |
| `events` | title/description/severity/population/signalIds all change as signals merge in over the active window | **Yes** | append/overwrite versioning (`iceberg_events.py`) |

Both still had to be Iceberg, not one Iceberg and one S3 JSON: `push`
queries "every unpushed signal" (for IDMC, also "every signal whose
`pushedState` lags") and "every open event" as filtered scans,
not point reads by key, and gold is the layer clear-api's incremental push
depends on — worth one query surface, not two storage formats picked
per-table on a whim. The SCD2 machinery below (§6.2/§6.3) is specific to
`events`; `signals` is a plain `Table.upsert`, no versioning columns.

### 6.1 Format decision: Apache Iceberg, not Delta Lake

Both are "Parquet data files + a metadata/transaction log" — the data
itself is never locked in either way, and either format's native `MERGE`
gives the standard SCD2 upsert-or-close-and-insert pattern for free
instead of hand-rolling versioned files + a compaction story.

The deciding factor is **governance, not engineering**, and it matters
more here than usual because this project already leans toward
self-hosted, sovereignty-conscious infrastructure (Infomaniak,
S3-compatible storage) rather than a single managed
vendor's stack:

- **Iceberg** was donated by Netflix to the **Apache Software
  Foundation**, which structurally requires a diverse committer/PMC base —
  no single company can dominate the roadmap by contribution volume alone.
  It also has broad *native*, multi-vendor support (Snowflake, AWS — S3
  Tables is built on it — BigQuery/BigLake, Trino, Flink) that isn't
  anchored to one company's compute product.
- **Delta Lake** was created by Databricks and donated to the **Linux
  Foundation**, which is genuinely open-license but doesn't carry the same
  anti-capture structural requirement — Databricks remains by far the
  dominant contributor and roadmap driver in practice. Its strongest
  support is naturally where Databricks sits in the stack.

**Caveat, deliberately not resolved here**: PyIceberg's native Python
write/merge path has historically lagged delta-rs's — this needs a direct
check (`pip show pyiceberg`, its current changelog, a small write/merge
smoke test) before committing, not an assumption carried over from either
side of this conversation. If PyIceberg's merge support turns out too
immature for a clean SCD2 implementation, that's a real reason to revisit
Delta despite the governance trade-off above — worth surfacing as a
blocker if hit, not silently working around.

### 6.2 SCD2 markers

```python
{
    "eventId": "...",              # business key, stable across versions
    "version": 3,                   # monotonic per eventId
    "effectiveFrom": "2026-09-10T12:00:00Z",
    "effectiveTo": None,             # None = current row
    "isCurrent": True,               # redundant with effectiveTo is None, kept for query ergonomics
    "contentHash": "sha256(...)",    # hash of the mutable fields — skip writing
                                       # a new version when nothing changed
    # ...the rest of today's event fields (title, description, severity,
    # signalIds, population, ...)
}
```

`effectiveTo: None` rather than a far-future sentinel date — this project
has no raw-SQL warehouse joins to keep NULL-free, and Iceberg/DuckDB both
handle NULL ranges cleanly. `contentHash` mirrors the content-hash dedup
pattern already used elsewhere in this codebase (IDMC's `_content_hash`,
the translation staleness check) — without it, every `push` run that
touches an event would write a "new version" even when nothing about it
actually changed, turning the history into noise instead of a signal.

```mermaid
flowchart TD
    NewSig["new signal merges into event"] --> Hash["compute contentHash<br/>over title/description/severity/signalIds/population"]
    Hash --> Cmp{"contentHash == current version's?"}
    Cmp -->|yes| Skip["no-op — current row stays current<br/>(avoids version-spam on idempotent re-runs)"]
    Cmp -->|no| Close["MERGE: close current row<br/>effectiveTo = now, isCurrent = false"]
    Close --> Insert["insert new row<br/>version += 1, effectiveFrom = now, isCurrent = true"]
```

### 6.3 Status

`iceberg_signals.py` (Type-1) is built, wired into `factory.py`, verified on
Dataminr, ACLED, and Darfur24.

`iceberg_events.py` (SCD2) was built and verified the same way, then
**stubbed** — every function is now a no-op (see the module's docstring).
Reason: a real gold events table and clear-api's own `Event` table would
both be written independently with no single source of truth, and that
synchronization question isn't decided yet. `_push` pushes signals only
until it is; `_temporal`/`_match`/`_gold` still run their in-memory
event-clustering logic (within a single run — cross-run merging is lost
along with the persistence), so `eventId`/`districtKey`/etc. keep flowing
through gold, they just don't reach clear-api or Iceberg. The real
implementation is recoverable with
`git checkout 2bba996 -- src/clear_pipeline/defs/gx_pipeline/iceberg_events.py`
once the sync design lands — not a `git revert` of the stub commit, which
also wired in ACLED/Darfur24 and moved gold signals onto Iceberg.

**§6.1's caveat resolved, not assumed.** Before writing any pipeline code,
PyIceberg 0.12.0 was installed and its actual write API checked directly:
`Table.upsert` exists but is Type-1 (updates matching rows in place —
wrong tool for SCD2, would destroy history), while `Table.overwrite(df,
overwrite_filter=...)` does exactly what's needed — atomically replace the
rows matching a filter with new content, so "close the current row +
insert the next version" happens as one commit. Confirmed empirically with
a standalone script against a real local Iceberg table before it was ever
wired into `factory.py`: append for a brand-new key, `overwrite` for a
changed one, full history retained, `isCurrent` scans return only the
current row. The pattern is now the exact content of `iceberg_events.py`'s
`merge_event`.

**Catalog**: `pyiceberg`'s SQL catalog (`ICEBERG_CATALOG_URI` /
`ICEBERG_WAREHOUSE`, `signals/config.py`, documented in `.env.example`).
It is shared by every gx pipeline Iceberg table. `ICEBERG_CATALOG_URI` has
no default: unset fails at `catalog()`. SQLite works for local runs; dev
and prod use the Postgres database below, set by clear-infra.

Checked before recommending Postgres for production, not assumed: does
"reuse the existing Postgres" mean literally `DAGSTER_POSTGRES_URL`?
`deploy/dagster.yaml` says no — that database is explicitly "DEDICATED to
Dagster... Dagster owns and migrates its own schema." Putting Iceberg's
tables there would violate a boundary this repo already drew on purpose.
The production value is a **separate database on the same Postgres
server** — same instance, so still genuinely "no new infrastructure," just
`CREATE DATABASE iceberg_catalog;` next to the one Dagster owns.

Verified against a real Postgres 16 instance (a throwaway container, not
assumed from docs): `postgresql+psycopg2://...` — the `+psycopg2` driver
suffix is required, plain `postgresql://` isn't enough for PyIceberg's
SQLAlchemy-based SQL catalog. `psycopg2` is already present transitively
via `dagster-postgres`, so no new dependency either. The catalog creates
exactly two tables (`iceberg_tables`, `iceberg_namespace_properties`) — no
collision risk with Dagster's own tables even before considering the
separate-database decision above.

Also checked, since it's the obvious follow-up question: can a write skip
the catalog entirely? PyIceberg's catalog-less `StaticTable` exists, but
it's backed by a `NoopCatalog` whose `commit_table` unconditionally raises
`NotImplementedError` — confirmed by reading the installed source, not
assumed. It's built for reading one known, pinned snapshot, not for the
ongoing merge pattern this table needs. Some catalog is structurally
required for writing — it's the thing that durably tracks "which
`metadata.json` is current" between separate Dagster run processes.

**`clearApiEventId` lives outside the Iceberg table on purpose** — a small
side JSON file (`gold/<source>/events_push_state/<eventId>.json`), written
only by `<source>_push`. It's operational push-cursor state, not business
content: baking it into the table would spawn a spurious new SCD2 version
on every push regardless of whether the event's content actually changed.
`<source>_push` is a pure *reader* of the Iceberg table — the only writer
is `<source>_gold`.

**Verified**: `tests/test_medallion_pipeline.py` now includes
`test_iceberg_events_scd2_versioning` (append, idempotent no-op, a real
content change producing v2 with v1 closed, full history queryable) and
the end-to-end Dagster test asserts against the actual Iceberg table
(`current_events_df`/`current_event`) instead of S3 JSON.

Gold **signals** stays Type-1 (Iceberg `Table.upsert`, no versioning
columns). That holds even for IDMC: clear-api keeps the current revision,
and gold only needs `pushedState` to know whether that revision was sent, not
a history of earlier ones. See §6's table.

## 7. A real wiring bug, found by testing rather than assumed away

The first draft wired Dagster's per-asset data dependencies with
`deps=["upstream_asset"]` plus a `**kwargs` catch-all parameter on the
downstream function, expecting Dagster to inject the upstream value by
name. **It doesn't** — `deps=` alone declares ordering only; Dagster
delivers an *empty* `kwargs` with no error, so every downstream asset would
have silently processed nothing.

Confirmed with a minimal reproduction before touching the real factory,
then fixed throughout with explicit input mapping:

```python
@dg.asset(name=f"{src}_silver", ins={"bronze_df": dg.AssetIn(key=f"{src}_bronze")})
def _silver(context, bronze_df: pd.DataFrame) -> pd.DataFrame:
    ...
```

This is exactly the class of bug a structural "does it import cleanly"
check would miss — worth calling out because it's why §8's end-to-end test
runs the real Dagster execution engine rather than calling functions
directly.

## 8. Verification

- **`tests/test_gx_pipeline.py`** — a real `dagster.materialize()`
  run (not mocked at the Dagster level) against a fake in-memory S3 and
  fake `create_signal`/`create_event`/`escalate_to_alert`. Two synthetic
  records in the same district merge into one gold event. Both push and
  get `pushedAt` stamped, and a second run against the same state
  re-pushes nothing, confirming the incremental cursor. This is the test
  that would have caught §7's bug. The `test_reconcile_*` cases cover
  supersession (§5.4).
- **`tests/test_gx_sync.py`** — **IDMC is a special case.** For sources
  with sync hooks, "re-pushes nothing" only holds while content and
  `retracted` are unchanged. A revision or a supersession flip must produce
  exactly one `updateSignalContent` and then go quiet. These tests run the
  same real Dagster graph against a naturally keyed in-memory clear-api to
  cover that. They cover create / update / probe, the bronze skip and its
  revert-after-failed-push case, `ClearApiNotFound`, retraction and
  reversal, and `grouping_key_drift`. They also assert that hookless sources
  never update or probe.
- **`ruff check`** — clean on every new/changed file.
- **`ty check`** — clean on `gx_utils.py` and `sources.py` (fixed one real
  finding: `DataminrGXSource.source` was a read-only `@property`
  against a `GXSource` protocol declaring a mutable `str` field —
  narrowed the protocol member to a read-only property). `factory.py`
  reports false positives against Great Expectations' dynamically-built
  Pydantic expectation classes, which no static checker resolves without
  GX-specific stubs — confirmed false by the real GX validation runs
  succeeding in the test above.
- **Existing suite**: `tests/test_signals_ingest_drain.py` still passes
  (17/18 — the one failure is a pre-existing sandbox permission error
  downloading a HuggingFace model, unrelated to this change and present on
  `dev` beforehand).

## 9. Not covered here

- Per-source quality-rule thresholds (blocking vs. non-blocking cutoffs) →
  task 2.
- Aggregations for ontology business objects beyond Signal/Event/Alert →
  task 3 (blocked on business-side ontology clarifications).
- IDMC-native event grouping → still undesigned. IDMC uses the drain's
  district+type grouping as-is, and revisions keep their event links
  (ADR 0011, still `proposed`; type-drift measurement open).
- Integration tests against real S3/clear-api → task 6.
