from datetime import date

from pydantic import model_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # Dataminr — optional so the Dagster code location loads in any environment
    # (e.g. CI, or before cutover). Presence is enforced at Dataminr poll time,
    # not at import, so a missing cred never breaks loading the whole instance.
    dataminr_client_id: str = ""
    dataminr_client_secret: str = ""
    dataminr_auth_url: str = "https://api.dataminr.com/auth/v1/token"
    dataminr_alerts_url: str = "https://api.dataminr.com/firstalert/v1/alerts"
    dataminr_token_ttl: int = 12600  # 3.5 hours in seconds
    # Default Dagster poll cadence in minutes (prod = 60). DATAMINR_POLL_INTERVAL_MINUTES
    # sets the default; the live value is editable from the Dagster UI (poll sensor →
    # Edit cursor → {"interval_minutes": N}) without a redeploy. NOTE: the legacy
    # POLL_INTERVAL_SECONDS / *_POLL_INTERVAL_MINUTES fields are inert Celery-beat relics.
    dataminr_poll_interval_minutes: int = 60

    # Legacy API fallback (firstalert-api.dataminr.com)
    dataminr_use_legacy: bool = False  # Set to true to force legacy API
    dataminr_legacy_base_url: str = "https://firstalert-api.dataminr.com"
    dataminr_legacy_user_id: str = ""
    dataminr_legacy_password: str = ""
    dataminr_alert_version: int = 19  # Legacy API alert version param

    # GDACS (public API — no auth required)
    gdacs_base_url: str = "https://www.gdacs.org/gdacsapi"
    gdacs_countries: str = "Sudan,Afghanistan,Venezuela"  # Comma-separated; GDACS spelling
    gdacs_poll_interval_minutes: int = 30
    gdacs_source_name: str = "gdacs"

    # ACLED (Armed Conflict Location & Event Data Project)
    acled_base_url: str = "https://acleddata.com"
    acled_username: str = ""
    acled_password: str = ""  # API key
    acled_countries: str = "Sudan,Afghanistan,Venezuela"  # Comma-separated; ACLED spelling
    acled_poll_interval_minutes: int = 60
    # ACLED publishes in weekly batches where event_date lags publication. The poll
    # overscans its (event_date-filtered) query window by this many days so
    # late-published-but-earlier-dated events aren't filtered out forever; the seen
    # set + clear-api idempotency dedup the overlap.
    acled_publication_lag_days: int = 14
    acled_source_name: str = "acled"
    acled_token_ttl: int = 23 * 3600  # 23 hours (valid 24h)

    # darfur24.com (Sudanese news outlet — public WordPress RSS, no auth).
    # Comma-separated feed URLs. English edition by default; the Arabic
    # primary edition lives at https://darfur24.com/feed/ — see
    # src/clients/darfur24.py for the duplicate-story caveat before adding it.
    darfur24_feed_urls: str = "https://darfur24.com/en/feed/"
    darfur24_poll_interval_minutes: int = 30
    darfur24_source_name: str = "darfur24"
    # Hours of failed fetches before one "feed is stale" error is logged. A
    # single 429 or timeout only logs a warning: the next poll recovers.
    darfur24_stale_alert_hours: float = 3
    # Country every darfur24 article is about. The drain resolves each
    # article's location from its text, scoped to this country's states and
    # districts (``Darfur24Connector.locate``), and falls back to the country
    # itself: a signal without a location is invisible in every country-scoped
    # UI view (expo-385). Must match a level-0 location `name` in the CLEAR API.
    darfur24_default_country: str = "Sudan"
    # ISO2 of that country. The place Claude names in an article is geocoded
    # within it (gazetteer, then LocationIQ) to reach a point; empty disables.
    darfur24_country_code: str = "sd"

    # IDMC IDU (Internal Displacement Updates, via the Helix Tools API). The
    # endpoint requires a registered `client_id` (query param) — request one
    # via IDMC; empty disables the poll. It has no server-side filter/
    # pagination: every poll fetches the entire global dataset and filters to
    # these countries + displacement types client-side. `idmc_countries` is
    # ISO3 (matches the `iso3` field on IDU rows), unlike ACLED/GDACS's
    # country-name lists.
    idmc_client_id: str = ""
    # AB9 is the Abyei Area that sits between Sudan and South Sudan
    idmc_countries: str = "SDN,AB9,AFG,VEN"
    # Maps the requirements doc's "Event types covered" (Conflict, Displacement,
    # Natural Hazards) onto IDU's own displacement_type values; anything else
    # (e.g. a future IDU category CLEAR hasn't scoped in) is dropped.
    idmc_allowed_types: str = "Conflict,Disaster"
    idmc_source_name: str = "idmc"
    idmc_poll_interval_minutes: int = 24 * 60  # daily, per the requirements doc

    # Sudan Witness (Centre for Information Resilience) — verified open-source
    # evidence on a public ArcGIS feature layer, no auth. CIR republishes the
    # whole layer (cadence unknown) and rows arrive weeks after their event
    # date, so a poll fetches every row since the floor — only when the layer
    # fingerprint (dataLastEditDate + row count) moved — and gx's content hash
    # skips unchanged rows. No date watermark.
    sudan_witness_source_name: str = "sudan_witness"
    sudan_witness_layer_url: str = (
        "https://services-eu1.arcgis.com/06WOSMGHsCnaFyMp/arcgis/rest/services/"
        "SUW_Incidents/FeatureServer/0"
    )
    sudan_witness_page_size: int = 1000  # the layer's maxRecordCount
    # D_Country values to keep. Rows with no country are always kept (they sit
    # inside Sudan); the ~1% elsewhere (Chad, Ethiopia…) is RSF diplomacy and
    # foreign logistics, which CIR's own public map hides too.
    sudan_witness_countries: str = "Sudan"
    # Min incident date (D_Verified_Date) ingested — in the query and client-side.
    # Fixed floor, not a rolling window: lower it to backfill.
    sudan_witness_min_incident_date: date = date(2026, 1, 1)
    # Daily. CIR reloads seen Mon 2026-10-12 and 2026-10-19, both ~07:26 UTC; cadence unconfirmed.
    sudan_witness_poll_interval_minutes: int = 24 * 60
    # Forced full pull even when the layer fingerprint is unchanged (safety net).
    sudan_witness_full_pull_max_age_hours: int = 7 * 24

    # Shared newsletter mailbox (IMAP, implicit TLS). Named after its role, not
    # the vendor, so other newsletters reuse it and a move to another host
    # renames nothing. Each newsletter source reads only its
    # own folder; empty credentials make those sources refuse to poll.
    clear_mailbox_imap_host: str = "mail.infomaniak.com"
    clear_mailbox_imap_port: int = 993
    clear_mailbox_imap_user: str = ""
    clear_mailbox_imap_password: str = ""

    # INSO security newsletters (gx-only, providers/inso.py).
    inso_source_name: str = "inso"
    # The mailbox folder this source reads; nothing else in the mailbox enters it.
    inso_imap_folder: str = "INSO-TEST"
    # Comma-separated From addresses accepted; anything else is quarantined.
    inso_allowed_senders: str = "reports@sdn.ngosafety.org"
    # Require a DKIM (aligned with From) or DMARC pass in the receiving server's
    # Authentication-Results. Turn off only in a local .env, for self-sent mail.
    inso_require_dkim: bool = True
    # Default cadence; editable live from the poll sensor's cursor.
    inso_poll_interval_minutes: int = 24 * 60

    # Manual — analyst-created signals (no poll, no lake blob). The drain reads
    # NEW signals with these source names straight from clear-api. No ingest
    # asset; a drain sensor checks for pending manual signals every N minutes
    # (low so an analyst's signal is classified/grouped promptly).
    #
    # A mirror of clear-api's TRUSTED_SOURCE_NAMES (src/resolvers/signal.resolver.ts):
    # the data_sources rows its createManualSignal accepts. Each must match a
    # data_sources row and the `source` clear-api tags on those signals; a name
    # missing here is marked FAILED as an unknown source instead of being
    # grouped. Comma-separated.
    #
    # There was a separate MANUAL_SOURCE_NAME here, defaulting to `manual`, from
    # the Celery era. It was dead and is gone (clear #1567): createManualSignal
    # rejects any name outside the three below, dev had no `manual` row at all,
    # prod had no signal from it, and no deployment set the variable. "Manual"
    # survives as the data_sources *type* of these three rows, not as a name.
    manual_trusted_source_names: str = "field_officer,partner,government"
    manual_poll_interval_minutes: int = 1
    # Whether `signals_drain_sensor` ships RUNNING. Non-polled sources (manual
    # signals, the sudan-war-x push feed) materialise no ingest asset, so this
    # sensor is the only thing that drains them; STOPPED, they wait until a
    # polled source happens to ingest. Set false (SIGNALS_DRAIN_SENSOR_RUNNING)
    # for an environment that hasn't cut over to the Dagster drain yet. Like
    # every default_status, it only applies until the sensor is toggled in the
    # Dagster UI.
    signals_drain_sensor_running: bool = True
    # Task Worker drain (clear-api ADR-0010): how often the sensor claims and
    # works Tasks. Tasks are user-requested and slow to produce; 5 minutes
    # keeps the Event page's "requested" state short without hammering the queue.
    task_poll_interval_minutes: int = 5
    # How often a Worker extends its lease while a handler runs (clear-api's
    # lease is 15 minutes by default; three heartbeats fit comfortably).
    task_heartbeat_minutes: int = 5

    # sudan-war-x — X posts pushed by an external poller to clear-api's
    # `POST /api/x/ingest` (clear-api ADR 0005: one DataSource row per push
    # feed). Like manual: no poll, no lake blob — the route already writes the
    # signal row (title/description/url/publishedAt) and the shared drain
    # sensor picks NEW rows up at `manual_poll_interval_minutes`. Must match
    # the feed's data_sources row name.
    sudan_war_x_source_name: str = "sudan-war-x"
    # Every post on the feed is about Sudan, but it arrives with no location —
    # the drain resolves one from the (mostly Arabic) text, scoped to this
    # country, and falls back to the country itself. Must match a level-0
    # location `name` in the CLEAR API.
    sudan_war_x_default_country: str = "Sudan"
    # ISO2 of that country. The place Claude names in a post is geocoded within
    # it (gazetteer, then LocationIQ) to reach district level; empty disables.
    sudan_war_x_country_code: str = "sd"

    # Redis
    redis_url: str = "redis://localhost:6379/0"

    # CLEAR API
    clear_api_url: str = "http://localhost:4000/graphql"
    clear_api_key: str = ""

    # LogIE roads & bridges (ArcGIS FeatureServers → locationMetadata).
    # Monthly sync; iso3 list is comma-separated. The roads view is multi-
    # country (covers SDN/AFG/VEN/SSD); bridges is world-wide LogIE.
    logie_roads_url: str = "https://services3.arcgis.com/t6lYS2Pmd8iVx1fy/arcgis/rest/services/Situational_Roads_view/FeatureServer/0"
    logie_bridges_url: str = "https://gis.logcluster.org/server/rest/services/LogIE/wld_trs_bridges_b_w_viewer/FeatureServer/0"
    logistics_iso3: str = "SDN,AFG,VEN"

    # Anthropic — signal-pipeline LLM calls go through providers/llm.py (the
    # LLM_<ROLE>_* env vars), NOT these settings. The old per-stage claude_model_*
    # overrides + the v1/Claude path were removed in the Dagster port.
    anthropic_api_key: str = ""

    # Speech-to-text (OpenAI Whisper) — hotline voice-note transcription
    # (defs/ground/transcribe.py). Dedicated provider, not one of the
    # LLM_<ROLE>_* roles: Whisper's API is audio-in/text-out, not a chat
    # completion, so providers/llm.py's abstraction doesn't fit.
    stt_api_key: str = ""
    stt_model: str = "whisper-1"
    # Empty uses the OpenAI SDK default (https://api.openai.com/v1). Set to
    # point at an OpenAI-compatible Whisper endpoint instead.
    stt_base_url: str = ""

    # Translation — comma-separated BCP-47 codes. 'en' is the canonical source and
    # is never a target. Empty string disables translation entirely. Default on.
    target_locales: str = "ar,fr"

    # Pipeline
    initial_lookback_days: int = 7
    # Below this the signal is dropped (no event created). Relevance is derived from
    # the glide Choice distribution as 1 - P("none") — Jev's total probability that
    # the text is SOME real disaster type rather than the explicit no-match option
    # (providers/jev.py). Recall-safe default (missing a real disaster costs far more
    # than processing a borderline non-event). NOTE: this replaced the earlier
    # `relevant` Noul, whose 0.47–0.55 calibration no longer applies — re-calibrate
    # against a live run with the distribution-based score (scripts/jev_classify_eval.py)
    # before tightening. Caveat: this gate measures "is it a real disaster TYPE", not
    # "is it a CURRENT incident" — a confident classification of a retrospective or
    # forecast about a real hazard scores high and is NOT filtered here.
    relevance_threshold: float = 0.3
    # Multilabel: a signal can carry several co-occurring disaster types. Beyond the
    # primary (the Choice's top code), every code whose probability in the glide
    # distribution is at/above this floor joins `disaster_types` (primary first).
    # Lower = more secondary labels. A Choice spreads probability across COMPETING
    # options, so this also surfaces near-synonym ambiguity (flood vs flash-flood),
    # not only genuine co-occurrence — keep it conservative. CALIBRATE on live data
    # (scripts/jev_classify_eval.py prints the distribution).
    signal_jev_multilabel_threshold: float = 0.15
    # Anti-misclassification floor on Jev's glide-code confidence. A specific code
    # picked below this is treated as unclassifiable and recorded as the taxonomy's
    # "other" catch-all (ot/po) instead of a force-fit specific type; Jev also has
    # an explicit "none" option (providers/jev.py). Conservative default — only very
    # flat (uncertain) distributions are caught. CALIBRATE before raising it: with 52
    # options a correct answer can still split probability across near-synonyms, so
    # too high a floor would demote correct classifications to "other". The eval
    # script (scripts/jev_classify_eval.py) prints the code-confidence distribution.
    signal_jev_min_code_confidence: float = 0.15
    # When the Jev failure rate in a single drain crosses this, the drain logs an
    # error (OpenRouter/Jev likely degraded — signals are being requeued, not
    # classified). Only evaluated when at least one signal was attempted in the run.
    signal_jev_failure_alert_rate: float = 0.25
    # ── Ingestion router (C-1445 §4) — occurrence/analysis routing ──────────────
    # Gate 2 (Jev occurrence/analysis, providers/router.py) emits two INDEPENDENT
    # Noul probabilities. Per label: asserted (yes) at/above `router_assert_threshold`,
    # denied (no) at/below `router_deny_threshold`. Jev DECIDES only when BOTH labels
    # land outside that uncertain middle band; any label left inside it abstains the
    # item to the LLM backstop (Gate 3). A wider band ⇒ more LLM calls (higher cost,
    # fewer Jev mistakes). CALIBRATE on a live routing eval before tightening — these
    # are first-cut defaults, not measured. router_assert_threshold must exceed
    # router_deny_threshold.
    router_assert_threshold: float = 0.6
    router_deny_threshold: float = 0.4
    # Event-branch gate (C-1445 slice 3, gx_pipeline `_reconcile`). False (default)
    # = SHADOW: the router labels every item and logs what it WOULD drop, but every
    # row still flows to materialization — no behavior change. True = the event
    # branch drops analysis-only rows (no Signal). Flip per source only once the
    # context branch (slice 4) gives analysis rows a home, else their data is lost.
    router_gate_active: bool = False
    # Context-branch write (C-1445 slice 4, gx_pipeline `_context`). False (default)
    # = SHADOW: the `_context` asset counts/logs the analysis-labelled rows it WOULD
    # ingest but writes nothing — no embedding cost, no clear-api mutation. True =
    # analysis/`both` rows are embedded and upserted into the knowledgebase. Rollout
    # order per source: land (shadow) → `router_context_active` True (analysis rows
    # now land in context) → `router_gate_active` True (event branch drops
    # analysis-only rows). Flipping the gate before the context write means
    # analysis-only rows are dropped from events yet never reach context — the one
    # window where their data is lost. `_check_router_rollout` warns on that ordering.
    router_context_active: bool = False

    @model_validator(mode="after")
    def _check_router_thresholds(self) -> "Settings":
        """The abstain band is meaningless unless deny < assert, both in [0, 1].
        Equal or reversed thresholds (e.g. from env overrides) would collapse the
        band so every Jev answer DECIDES and the LLM backstop is never reached —
        reject at load rather than silently routing on borderline scores."""
        lo, hi = self.router_deny_threshold, self.router_assert_threshold
        if not 0.0 <= lo < hi <= 1.0:
            raise ValueError(
                "router thresholds must satisfy "
                f"0 <= router_deny_threshold ({lo}) < router_assert_threshold ({hi}) <= 1"
            )
        return self

    @model_validator(mode="after")
    def _check_router_rollout(self) -> "Settings":
        """Warn (don't reject) on the one unsafe flag ordering: the event gate
        active while the context write is still shadow. In that window an
        analysis-only item is dropped from the event branch yet never ingested
        into the context branch, so its data is lost. A deliberate drop-only
        config is legitimate (hence a warning, not an error), but it is almost
        always a mis-sequenced rollout — enable `router_context_active` first."""
        if self.router_gate_active and not self.router_context_active:
            import logging

            logging.getLogger(__name__).warning(
                "router_gate_active is True but router_context_active is False: "
                "analysis-only items will be dropped from the event branch and NOT "
                "ingested into context (data loss). Enable router_context_active first.",
            )
        return self

    dedup_ttl_hours: int = 48
    dataminr_source_name: str = "dataminr"
    max_pages_per_poll: int = 50  # Safety cap on pagination

    # S3 storage (for population GeoTIFF and other assets)
    s3_endpoint: str = ""
    s3_bucket: str = ""
    s3_region: str = "auto"
    s3_access_key_id: str = ""
    s3_secret_access_key: str = ""

    # Iceberg catalog for the gx pipeline's tables. Required, no default.
    # See docs/data-quality-medallion-implementation.md §6, "Catalog".
    iceberg_catalog_uri: str = ""
    iceberg_warehouse: str = ""  # defaults to f"s3://{s3_bucket}/gold-iceberg" when empty

    # API server
    api_port: int = 8000
    api_shared_secret: str = ""  # Shared secret for clear-api → pipeline calls

    # Observability
    logtail_source_token: str = ""
    sentry_dsn: str = ""
    sentry_env: str = "development"
    # Prometheus Pushgateway for run/GX-gate metrics; empty disables pushing.
    pushgateway_url: str = ""
    observability_service_name: str = "clear-context-pipeline"
    log_level: str = "INFO"
    # A run STARTED/STARTING longer than this is reported to GlitchTip by
    # stuck_run_monitor_sensor (catches OOM-orphaned runs / launch stalls that
    # would otherwise pin the queue unnoticed).
    stuck_run_alert_minutes: int = 30

    # NOTE: the clear-pipeline `insights` per-Claude-call telemetry is intentionally
    # NOT wired in the Dagster port — LLM calls go through providers/llm.py, which
    # has no insights hook. Call-level telemetry is dropped for the signal pipeline;
    # a per-run guardrail (below) bounds spend instead.

    # Cost guardrail: a single classify_group drain run processes at most this many
    # signals (each grouped signal makes one rewrite LLM call). Prevents a runaway
    # run — up to _MAX_BATCHES * _BATCH_SIZE = 10k signals — from an unbounded spend.
    signal_max_signals_per_run: int = 2000

    # Cost guardrail for the crisis-enrichment drain: at most this many crises
    # enriched per run (each fires three Claude calls — narrative + scenarios +
    # needs). Lower than the signal cap because each crisis is far pricier. The
    # remainder stays PENDING and drains on the next tick.
    crisis_max_crises_per_run: int = 25

    # Suppress alert escalation (and the email fan-out it triggers) when the
    # signal's publishedAt is older than this many hours. Backdated Dataminr
    # alerts and replayed signals were firing immediate emails for week-old
    # incidents, which the analyst team experiences as "wrong alert" — the
    # email is technically correct but stale. Set to 0 to disable the gate.
    alert_max_signal_age_hours: int = 48

    # How often the alert-email flush runs, in minutes. clear-api's `createAlert`
    # queues an email per matching subscriber instead of sending it, and this
    # cadence is what actually sends — rolling a recipient's alerts into one
    # digest when a burst gave them more than clear-api's
    # ALERT_EMAIL_DIGEST_THRESHOLD inside its window (clear #1731).
    #
    # It is a ceiling on how long an alert email waits, so it trades promptness
    # against how much of a burst one flush can see. 5 minutes keeps "immediate"
    # honest while still catching a burst whole: the 48-alert incident arrived
    # inside a single 3.7-second materialisation.
    #
    # NOTE: nothing else sends alert email. With `alert_email_flush_sensor`
    # stopped, subscribers get NONE — which is why it ships RUNNING.
    alert_email_flush_interval_minutes: int = 5

    # (Removed: default_population_displaced / default_population_affected — the
    # pipeline no longer invents a last-resort population constant; an unknown
    # population is left null rather than fabricated.)

    # IOM DTM API — displaced-person data per admin level
    iom_dtm_base_url: str = "https://dtmapi.iom.int/v3"
    iom_dtm_subscription_key: str = ""  # empty disables DTM backfill
    iom_dtm_country_name: str = "Sudan"
    iom_dtm_admin0_pcode: str = "SDN"
    # IOM DTM "Operation" (data-gathering project). The default points at the
    # currently-active Sudan project; older operations exist on the API but
    # are out-of-date and dominate when no filter is applied.
    iom_dtm_operation: str = "Armed Clashes in Sudan (Overview)"
    # Optional lower bound on round number. Leave unset (0/None) to fetch all
    # rounds and let the aggregator pick the newest per pcode — that gives
    # us full backtrack history. Set to a specific round to constrain.
    iom_dtm_from_round: int = 0
    # DTM returns one row per (destination × origin × reason × assessmentType).
    # Comma-separated priority list: BA (Baseline Assessment = current IDP
    # stock) fills each pcode first; FM (Flow Monitoring = transit) fills the
    # remaining gaps. This avoids the BA+FM double-count while picking up
    # districts that only have FM data (Khartoum, At Tina, etc.). Each upserted
    # row records which assessmentType produced it. Set to empty string to
    # disable filtering and pool all types — only safe when the data has no
    # BA/FM overlap.
    iom_dtm_assessment_type: str = "BA,FM"

    # DTM Flash Alert narrative bulletins — a different product from the IOM DTM API above.
    # Ingested only by gx (`IOMDTMFlashAlertsGXSource`).
    iom_dtm_flash_alerts_source_name: str = "iom_dtm_flash_alerts"
    # Every country in one export, no server-side filter: `iom_dtm_flash_alerts_countries` filters client-side.
    iom_dtm_flash_alerts_export_url: str = "https://dtm.iom.int/flash-reports-export"
    iom_dtm_flash_alerts_countries: str = "Sudan"
    # ISO2 per `field_country1` for geocoding to a point; a missing country still reaches state/district.
    iom_dtm_flash_alerts_country_codes: dict[str, str] = {"Sudan": "sd"}
    # IOM asks for polling at most once or twice daily; bulletins publish irregularly (~monthly for Sudan).
    iom_dtm_flash_alerts_poll_interval_minutes: int = 60 * 24

    # ─── Nominatim geocoder (currently LocationIQ as the backend) ────────────
    # The Nominatim-compatible geocoder client uses these. We talk to
    # LocationIQ's free tier (5,000 req/day, 2 req/sec burst), but the code
    # is named for the protocol so we can switch to MapTiler / self-hosted
    # Nominatim / similar by changing only these two settings.
    locationiq_api_key: str = ""  # empty disables the geocoder entirely
    locationiq_base_url: str = "https://us1.locationiq.com/v1"
    # ISO-3166-1 alpha-2 codes the geocoder may resolve into — the
    # pipeline's supported countries. Biases the geocode query
    # (`countrycodes=`) and filters out any candidate resolving outside the
    # set. Comma-separated. Default covers all three POC countries; a
    # cross-country mis-resolution is still caught downstream by clear-api's
    # same-A2 check against the signal's source coordinates.
    geoparser_country_codes: str = "sd,ve,af"
    # The one geocoding flow (V6, D-0291): countries whose drained signals are
    # placed by `place_signal`, from every source. Comma-separated ISO-3166-1
    # alpha-2. Empty means off: the drain places signals as before. For these
    # countries the builders write no geoparser point at ingest (D-0289).
    # Setting it on dev or prod is ticket #1667, by a person.
    placement_flow_country_codes: str = ""
    # Country scope for geoparsing hotline messages (defs/ground/stages.py).
    # Hotline messages carry no coordinates, so unlike signals the country
    # can't be inferred per message. Comma-separated ISO-3166-1 alpha-2.
    ground_hotline_country_codes: str = "sd"
    # Hybrid geo-resolver: try the offline GeoNames gazetteer in clear-api
    # (`resolveGazetteerLocation`) before LocationIQ. Transliteration-tolerant
    # and quota-free; LocationIQ then only handles the landmarks/POIs the
    # gazetteer lacks. Kill-switch to fall back to LocationIQ-only.
    #
    # Ships DARK (False): the `resolveGazetteerLocation` field must be deployed
    # in clear-api first — until then an unknown GraphQL field is an *error*,
    # not a graceful miss, so every signal would log an error before falling
    # back. Flip to True only after clear-api's gazetteer resolver is live.
    geoparser_use_gazetteer: bool = False
    # Minimum pg_trgm similarity (0–1) for a fuzzy gazetteer match. Lower =
    # more recall but more false matches (caught downstream by the same-A2
    # check against source coords). 1.0 would accept only exact hits.
    geoparser_gazetteer_min_similarity: float = 0.45

    # User-Agent string sent on every geocoder request. Required by both
    # OSMF Nominatim policy and LocationIQ TOS. Identifies the application
    # so the provider can reach us if our traffic looks problematic.
    geocoder_user_agent: str = (
        "clear-pipeline/1.0 (https://clearinitiative.io; ops@clearinitiative.io)"
    )

    # Cache TTLs (seconds) per response status. Successful geocodes are
    # cached aggressively (~6 months) since place names rarely change.
    # Empty results are cached for ~7 days — they might exist later.
    # Bumped down from 30 days after we discovered a burst of poisoned
    # `no_result` writes during a bad-config window (May 25 – June 9, 2026)
    # blocked ~2 weeks of Sudanese geocoding lookups. 7 days keeps the cache
    # useful for repeat-question workloads (same signal-week still hits the
    # cache) while ensuring transient upstream misbehaviour heals within a
    # week instead of a month.
    # Errors are cached briefly so we don't hammer the geocoder while it's
    # degraded but also recover quickly when it comes back.
    geocoder_cache_ttl_ok_seconds: int = 6 * 30 * 24 * 60 * 60  # ~180 days
    geocoder_cache_ttl_no_result_seconds: int = 7 * 24 * 60 * 60  # 7 days
    geocoder_cache_ttl_error_seconds: int = 60 * 60  # 1 hour

    # Rate-limit floor (seconds between calls). LocationIQ free tier allows
    # 2 req/sec burst; we play it safe at 1 req/sec sustained so multiple
    # Celery workers can share the budget without coordination.
    geocoder_min_interval_seconds: float = 1.0

    # Circuit breaker: trip after this many consecutive failures, stay open
    # for this many seconds. While open, the client returns None instead of
    # calling the geocoder — callers fall back to coord-based resolution.
    geocoder_circuit_failure_threshold: int = 3
    geocoder_circuit_open_seconds: int = 5 * 60  # 5 minutes

    model_config = {
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        # Tolerate unknown keys in .env so a stray/legacy var doesn't crash boot.
        # The pipeline still warns via missing-field errors for required vars.
        "extra": "ignore",
    }


settings = Settings()


def placement_flow_countries() -> frozenset[str]:
    """The ISO2 codes (lower case) in ``placement_flow_country_codes``."""
    return frozenset(c.strip().lower() for c in settings.placement_flow_country_codes.split(",") if c.strip())
