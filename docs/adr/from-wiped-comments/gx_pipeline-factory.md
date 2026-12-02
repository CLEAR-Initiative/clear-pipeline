# `src/clear_pipeline/defs/gx_pipeline/factory.py`

From commit `2bcff37`. The asset and check counts in the module and
`build_gx_source_assets` docstrings (9 assets, 6 checks) were stale since the
router stages were added, and are dropped. `_quarantine_check`'s docstring was
its Dagster description, so it moved to `description=` and stays in the code.

## Decisions

- **:11–37** Optional source hooks and what each one turns on:
  - `group_member`/`resolve_group`: supersession in `_reconcile` (IDMC). Both or
    neither (:413–414): one alone can't produce a verdict, and running half of it
    silently is worse than not running.
  - `content_hash`/`content_update_input`: skip unchanged rows at bronze, push
    revisions and retractions (IDMC, Sudan Witness).
  - `raw_format`/`sidecar`: a non-JSON raw blob and a provenance JSON next to it
    (INSO: `.eml` + IMAP uid/auth).
  - `quarantine_reason`: turns quarantine on. A record it rejects at bronze, or
    one whose `parse`/`to_silver_inputs` raises `Quarantined`, lands in
    `quarantine/<source>/` with its reason, and the blocking
    `quarantine_empty` check turns the run red (INSO).
  - `to_silver_inputs`: one record fans out into several signals (INSO).
  - `extract`/`extraction_version`: an LLM stage between bronze and silver,
    `<source>_extract`. Its answer is stored under `extracted/` per version, so
    silver and any rerun read it back instead of calling the model again.
  - `classify`: replaces Jev in this factory's classify stage (INSO). Only its
    severity reaches clear-api; the shared drain still groups with Jev
    (`docs/inso-spec.md`, "Shadow classification").
  - `commit_watermark`: called once `_push` runs, for a source whose
    `set_watermark` only stages its cursor (INSO).
- **:46–56, :91–93** Single-flight per source: `_reconcile`, `_gold` and
  `_push` share the `gx_<source>_gold` pool, and `deploy/dagster.yaml` runs
  pools at run granularity with a limit of 1, so a run containing any of them
  queues while another holds the slot. Pools sit on the assets, not the job, so
  an ad-hoc UI materialization of a subset is queued too (a job run tag would
  miss it). This is load-bearing because `_reconcile` read-modify-writes whole
  groups: Iceberg rejects the stale writer's commit (it validates against the
  snapshot its table handle read), so an overlap fails a run rather than
  corrupting gold, but only while the read and the write share one handle, and
  `_push` calls clear-api before its own commit.
- **:97–100** `GX_RETRY_POLICY` retries transient faults (an S3 timeout while
  Iceberg reads metadata) only on steps safe to re-run: bronze re-polls the same
  window (its watermark holds until the step succeeds) and gold's upsert is
  keyed on externalId. Never on push, which writes to clear-api.
- **:103–104** `"retract"` is the only `resolve_group` verdict that retracts.
  Any other value keeps the row, so an unexpected value can never retract.
- **:108–110** `_IdConflict`: createSignal answered CONFLICT, the minted id is
  held by another (source, externalId). No retry fixes it; `_push` counts it as
  `conflict` and logs it for a person.
- **:127–128** `_has_location`: sources anchor differently (ACLED lat/lng,
  Dataminr geoparse, DTM Flash Alerts the country only).
- **:138–139** `_already_synced` needs both checks, gold holds the hash AND
  Postgres received it: either alone misses a revert after a failed push
  (h1 → h2, push fails → h1).
- **:147–152, :160–162** The ingestion router (C-1445 slice 3) is wired per
  source during rollout: only `ROUTER_SOURCES` get the `_route` asset and the
  event-branch gate. `iom_dtm_flash_alerts` stays out until its
  displacement-flows integration lands.
- **:222–223** Bronze keys are per revision: the stored `rawS3Key` moves only
  when `_push` lands the revision, so drains never read a newer blob.
- **:258–260** The watermark only advances after a clean batch; a partial
  failure holds it so the next poll retries the window. It is the last step, so
  a step that raises earlier (the Iceberg read) holds it too.
- **:330–331** A fan-out silver row is keyed by its own signal's externalId,
  not the record's.
- **:367–370** Silver's output is a source-agnostic `IntakeRecord` (C-1445 §3),
  the artifact the router forks on; the event branch gets the clear-api input
  back with `to_signal_input()`.
- **:391–395, :462–464, :553–554** The document segment's envelope (chunks,
  images, pre-decided route) has its own column and never goes inside
  `signalInput`, the stripped clear-api input that the event, gold and push path
  reads. `_route` and `_context` restore it with `apply_envelope`; it is None
  for an ordinary signal.
- **:403–404** `severity` is built as an object column: mixed int/None would
  infer float64 and turn unknown severity into NaN, which `classify_signal`
  rejects and `_match` counts as a known value.
- **:442, :470–473** The router must never break ingestion: a provider that
  can't be built skips the LLM gate, and a routing failure defaults the row to
  occurrence (today's path) and logs the cause and the item so a systematic
  failure is diagnosable.
- **:457–460, :551, :709–713** Classification runs before the router: the event
  type is a per-item field both branches need, so it is extracted once and
  folded onto the intake record. A source's own `classify` hook (INSO) owns
  severity too: its answer replaces silver's severity in the row and in the
  signalInput `_push` sends. Relevance and type stay in gold: the shared drain
  re-classifies every pushed signal with Jev, and Jev's answer decides the event.
- **:539–541** `_context` imports the knowledgebase module and the embedding
  client lazily, to keep them out of the gx import graph and off the shadow path.
- **:588–594** `_reconcile` sits after `_classify`/`_route` and before
  `_geo`/`_match`: a retracted or superseded row must never reach `_match`,
  which would fold it into event severity and casualty totals. Dropping a row
  after it was classified only wastes a few Jev calls, never a wrong label.
  Gold is read by a plain call, not an `AssetIn` on `<source>_gold`: gold
  depends on this asset, so that would be a cycle.
- **:596–601** The router gate in `_reconcile` is SHADOW by default: it logs
  what it would drop and keeps every row until `router_gate_active` flips.
  Enable `router_context_active` for the source first, or dropped analysis-only
  rows reach neither branch (see `_check_router_rollout`).
- **:626–628, :641–642, :651, :662–666** Reconcile reads every stored gold row
  in a group this poll touched, so a row superseded by a later poll is revisited.
  Rows on both sides use the freshly polled copy (its role may be revised).
  RETRACT rows skip `_gold`'s overwrite, so reconcile refreshes their stored
  content whenever they are in the batch, even without a flip; otherwise their
  rawData freezes and a later poll resolves the group from a stale role.
- **:675–676** `upsert_signals` replaces the whole row: write back the full gold
  row, never a sparse patch, which would blank the other columns.
- **:682** Retraction flips change the row's `sync_state`, so `_push` sends them.
- **:685–686** Superseded batch rows are dropped rather than stored as
  retracted: absent from gold, they have nothing to correct downstream.
- **:776–781** `_load_open_gold_event_ids` only returns events still inside the
  active window: a new signal in that district and type starts a fresh event,
  the same semantics as production's active-events cache.
- **:790–791** Date-only timestamps (ACLED's `event_date`) are treated as UTC,
  like the rest of the pipeline.
- **:817–818** Two new signals in the same (district, type) in one run join the
  same fresh event.
- **:875, :889–890** Event severity is the highest known severity of its
  signals, and stays null while every signal's severity is unknown: no invented
  floor.
- **:908–909** `routeOccurrence` is carried into gold so `_push` can exclude
  analysis-only rows across runs.
- **:923–927** `_key_drift` only detects: clear-api links are sticky, so a
  revised row whose (districtKey, eventType) changed stays in its old event
  (ADR-0011). An `eventType` change may be classifier noise.
- **:950–951, :1013** Only sources that revise rows in place get the
  `grouping_key_drift` check; elsewhere a re-processed row's drift is classifier
  noise. The check warns and blocks nothing.
- **:966** `_gold` copies each bundle: a retried attempt may get the same input
  objects back.
- **:980–982, :991** A re-merged signal keeps its push state instead of letting
  the Type-1 upsert reset it to unpushed (a re-push loop). Drift is read before
  the upsert overwrites the stored key.
- **:1030–1031** An alias is recorded when Postgres keeps another id for a row:
  a row that predates pipeline ids keeps its Prisma id.
- **:1049–1050** Reaching push means bronze to gold all succeeded, so the source
  watermark is committed there; a row whose create fails is retried from gold,
  not from the source.
- **:1054–1059** The router gate is also applied at push: a gold row labelled
  analysis-only is never created, even one stored by an earlier shadow run whose
  push failed. The reconcile gate only sees one batch; `signals_to_sync` scans
  the whole table, so this is the only place that makes "analysis-only → no
  Signal" hold across runs.
- **:1091–1093** From createSignal, CONFLICT means the id belongs to another
  (source, externalId). From an update, CONFLICT is a concurrent change and
  transient, so only the create raises `_IdConflict`.
- **:1098–1099** get-or-create may return an older row (an earlier half-failed
  push, or one production created): it is brought up to date with an update.
- **:1112** A Signal deleted in clear-api (admin delete or DB reset) is not
  re-created.
- **:1120** A probe lands on a row an earlier create left unrecorded.
- **:1143–1144** Aliases are written first: a row is marked pushed only once its
  alias is stored, so a failed write re-creates it next run and records it again.
- **:1173–1174, :1190** An empty bronze poll or an empty silver batch is the
  normal steady state, not a defect: the shape checks pass with `skipped`.
- **:1197** Any unlocated silver row warns (a location-less signal can't join an
  event); a majority blocks.
- **:1219–1225** A source that never geoparses has a structurally null
  `districtKey` (Sudan Witness anchors on CIR point coordinates). The geo check
  reports instead of warning, and `_match` gives each such signal its own event.
- **:1291–1292** Only a source whose sole ingestion path is this job gets a poll
  sensor. It is built RUNNING because a fresh sensor name inherits no UI toggle
  state.
- **:1301–1304** A source with a fixed cadence (ReliefWeb weekly) gets a cron
  schedule instead, built STOPPED: the full run includes the push, so an
  operator enables it deliberately, first for the dev validation, then for the
  cutover.

## Hacks to fix

- **:11–15, :168–181, :1023–1024** The optional hooks are outside the
  `GXSource` Protocol and probed with `getattr`, so nothing type-checks them.
- **:5–9, :1018–1022** Gold events are stubbed and `_push` only pushes signals;
  see `gx_pipeline-iceberg_events.md`.
- **:41–44, :118–119, :763** `<source>_geo` clusters on a heuristic district
  key: the second part of the geoparser's `display_name`, not a real admin-2
  lookup, which needs a clear-api location that only exists after push.
  `_push` resolves the authoritative admin-2.
- **:45, :883–884** Merged events get no LLM rewrite of title and description:
  the latest signal's title and description win.
- **:55–56** In-process execution (`dg launch`) skips the run queue, so the
  single-flight pool does not guard it.
- **:242–243** Bronze rewrites an unchanged row's blob (same content, same
  per-revision key) before the skip check drops it.
- **:360–362** TODO(#1491): a row whose externalId can't be minted into a
  Signal id is dropped and lost, because the watermark has already moved on.
  Decide between quarantine and a GX row-level gate (an unprefixed id is a
  connector bug).
