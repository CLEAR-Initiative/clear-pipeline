# `src/clear_pipeline/defs/gx_pipeline/sources.py`

From commit `2bcff37`. The comment above `GX_SOURCES` (:609–610) said IDMC has
no native grouping; `IDMCGXSource` now has group hooks, so it was stale and is
dropped.

## Decisions

- **:1–17** Adapters call `providers/<source>.py` directly instead of wrapping
  the `defs/signals` connectors, so this package has no import dependency on
  `defs/signals`. `defs/signals/` runs the production poll → drain pipeline and
  its connectors carry drain-only methods (`project`,
  `to_content_update_input`); once the gx pipeline replaces it,
  `defs/signals/` can be deleted with no change here.
- **:15–17, :105–109, :159–161** `to_silver_input` is a pure transform with no
  clear-api write, built on `build_signal_input(..., promote=False)`. Unlike the
  production connector's `to_signal_input`, it never promotes a geoparser
  candidate to a real L4 location row.
- **:49–52** `Quarantined` is raised from `parse` or `to_silver_inputs` by a
  source with the quarantine hook: `_silver` moves the raw blob to
  `quarantine/` with the message as the reason and goes on with the batch.
- **:64–66** `source` is the DataSource name in clear-api, and also the S3
  prefix (`raw|silver|gold/<source>/…`) and every asset's name prefix.
- **:73** Every signalInput's externalId starts with `id_prefix`, the
  provider's `ID_PREFIX`.
- **:113–118** `mark_seen` is called only after `_push` confirms the create.
  Sources with a seen-set (ACLED, Darfur24) must not rely on the `defs/signals`
  drain to fill it: this pipeline runs independently and needs its own mark.
  Dataminr dedups on its watermark alone, so it has none.
- **:225** Darfur24 ignores `since`: its RSS feed has no time window.
- **:257–258** Darfur24 never calls the geoparser: news articles carry no
  coordinates to enrich from.
- **:267–273** IDMC's only ingestion path is gx. IDU rows revise in place (same
  `idu_id`), so the sync hooks let bronze skip unchanged rows and `_push` send
  revisions and retractions. Only gx-only sources get a poll sensor: the other
  sources share watermarks and seen-sets with the `defs/signals` poll, which a
  second poller would race.
- **:321–334** One IDU `event_id` can have several role-tagged rows
  (Recommended figure vs Triangulation) competing for the same displacement;
  the rules are in `providers/idmc.py`. `group_member` reads only stored
  `rawData`, so a polled row and a gold row compare alike. `resolve_group`
  returns a verdict per member of one group: `"retract"` removes, anything else
  keeps; it is total over `members` and reversible when the group changes.
- **:340–343** Sudan Witness: CIR republishes the whole layer, so every poll
  fetches all rows since the floor and the sync hooks skip unchanged rows. No
  seen-set and no group hooks: one row is one piece of evidence, nothing
  supersedes it.
- **:349–353** `resolves_district = False` for Sudan Witness: CIR gives point
  coordinates, so the source skips the geoparser and `districtKey` is always
  null. That is expected, so the geo check reports instead of warning.
- **:401–402** DTM Flash Alerts: every poll returns every flash alert, so the
  sync hooks dedup.
- **:423** Bronze stays raw: the untouched original record, not the decoded
  fields.
- **:442–443** The L0 location lookup lets failures propagate: better that
  silver fails than push a signal with no location and no countries.
- **:452–453** DTM Flash Alerts silver sets the country only: the drain
  locates the flash alert from its text (`IOMDTMFlashAlertsConnector.locate`).
- **:471–482, :498–502, :562–568** INSO: the IMAP cursor (`UIDVALIDITY:UID`)
  replaces the date watermark. `set_watermark` (a clean bronze batch) stages
  it and `commit_watermark` (`_push` reached) advances it, so an email whose
  silver or classify step fails is fetched again next poll. Quarantined emails
  advance it too; they are replayed from quarantine, not by rewinding. `poll`
  first drops a cursor an earlier run staged but never committed: a bronze that
  fails won't restage, and `_push` would commit the stale cursor past an email
  that never reached gold.
- **:486** A new INSO prompt version re-extracts; any other rerun reads the
  stored answer.
- **:519–520** INSO's bronze key is the email's content hash, not its serial:
  an email that fails to parse must still land somewhere.
- **:524–525** An unreadable Date header gives `""` (an `unknown` day
  partition); `parse` then quarantines that email.
- **:584–585** INSO resolves the country before the LLM call, so an unknown
  country never costs a call.

## Hacks to fix

- **:312–313, :391, :461** The optional hooks (sync, group-supersession,
  quarantine, extract, …) are outside the `GXSource` Protocol and probed with
  `getattr` in `factory.py`, so the type checker does not check them. See the
  same entry in `gx_pipeline-factory.md`.
