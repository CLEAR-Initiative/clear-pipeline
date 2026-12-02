"""Generic GX-gated bronze -> silver -> gold asset factory.
``build_gx_source_assets(source)`` produces one source's full pipeline: 9
assets (10 with extract) + 6 GX checks (7 with quarantine) + 1 job. Nothing writes to clear-api until
``<source>_push``. Bronze/silver stay S3 JSON; gold signals are Iceberg,
Type-1 (`iceberg_signals.py`). Gold events persistence is STUBBED for now
(`iceberg_events.py`) pending a decision on keeping it synchronous with
clear-api's own Event table — see that module's docstring and
docs/data-quality-medallion-implementation.md §6. ``_push`` only pushes
signals until that lands.

**Add a data source = add a ``GXSource`` to ``sources.py``** — this
module needs no change, mirroring ``defs/signals/factory.py``'s
``build_source_assets(connector)``. Optional hooks, probed via ``getattr``
(outside the Protocol); without them a source passes through and is
create-only:

  - ``group_member``/``resolve_group``: supersession in ``_reconcile``
    (``IDMCGXSource``).
  - ``content_hash``/``content_update_input``: skip unchanged rows at bronze,
    push revisions and retractions (IDMC, Sudan Witness).
  - ``raw_format``/``sidecar``: a non-JSON raw blob and a provenance JSON
    next to it (``InsoGXSource``: ``.eml`` + IMAP uid/auth).
  - ``quarantine_reason``: turns quarantine on — a record it rejects at
    bronze, or one whose ``parse``/``to_silver_inputs`` raises
    ``Quarantined``, lands in ``quarantine/`` with its reason, and a 7th
    check, ``quarantine_empty``, turns the run red (INSO).
  - ``to_silver_inputs``: one record fans out into several signals (INSO).
  - ``extract``/``extraction_version``: an LLM stage between bronze and
    silver, ``<source>_extract`` (INSO). Its JSON answer is stored under
    ``extracted/`` per version, so silver and any rerun read it back instead
    of calling the model again; silver then gets it as
    ``to_silver_inputs(record, source_id, extraction)``.
  - ``classify``: replaces Jev in this factory's classify stage (INSO). Only
    its severity reaches clear-api; the shared drain still groups with Jev
    (docs/inso-spec.md, "Shadow classification").
  - ``commit_watermark``: called once ``_push`` runs, for a source whose
    ``set_watermark`` only stages its cursor (INSO).

Simplifications, each with an upgrade path (details in the doc §5):

  - ``<source>_geo`` clusters on a heuristic district key (geoparser
    `display_name`, not a real admin-2 lookup — that needs a
    clear-api-resolved location, which only exists post-push). The
    authoritative admin-2 is resolved in ``<source>_push`` instead.
  - No LLM rewrite of merged event title/description — bootstrap only.
  - Single-flight per source: ``_reconcile``, ``_gold`` and ``_push`` share
    the ``gx_<source>_gold`` pool, and ``deploy/dagster.yaml`` runs pools at
    run granularity with a limit of 1, so a run containing any of them queues
    while another holds the slot. Pools sit on the assets, not the job, so an
    ad-hoc UI materialization of a subset is queued too (a job run tag would
    miss it). Load-bearing because ``_reconcile`` read-modify-writes whole
    groups: Iceberg rejects the stale writer's commit (it validates against
    the snapshot its table handle read), so an overlap fails a run rather than
    corrupting gold — but only while the read and the write share one handle,
    and ``_push`` calls clear-api before its own commit. In-process execution
    (``dg launch``) skips the run queue and is not guarded.
"""

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import dagster as dg
import pandas as pd

from clear_pipeline.defs.gx_pipeline import iceberg_events, iceberg_signals
from clear_pipeline.defs.gx_pipeline.gx_utils import validate_dataframe
from clear_pipeline.defs.gx_pipeline.signal_ids import InvalidExternalId, mint
from clear_pipeline.defs.gx_pipeline.sources import GXSource, Quarantined
from clear_pipeline.defs.run_limits import max_runtime_tags
from clear_pipeline.defs.signals import lake
from clear_pipeline.defs.signals.poll_sensor import build_poll_sensor
from clear_pipeline.providers.clear_api import (
    ClearApiNotFound,
    GraphQLErrors,
    create_signal_for_sync,
    dagster_run_id,
    pipeline_run,
    update_signal_content,
)
from clear_pipeline.providers.intake_record import IntakeRecord
from clear_pipeline.providers.llm import make_llm_provider
from clear_pipeline.providers.router import RouterMetrics, route
from clear_pipeline.providers.signal_classifier import classify_signal
from clear_pipeline.providers.event import ACTIVE_EVENTS_WINDOW_DAYS
from clear_pipeline.signals.config import settings

_BRONZE_COLUMNS = ["externalId", "publishedAt", "s3Key"]
_SILVER_COLUMNS = ["externalId", "signalId", "publishedAt", "title", "description", "severity", "envelope"]

# Concurrency pool shared by every asset that writes a source's gold table
# (see the module docstring and deploy/dagster.yaml's `concurrency.pools`).
# https://dagster.io/docs/guides/operate/managing-concurrency/concurrency-pools
def gold_pool(source: str) -> str:
    return f"gx_{source}_gold"

# Re-runs a step that failed on a transient fault, such as an S3 timeout while
# Iceberg reads table metadata. Only on steps that are safe to re-run: bronze
# re-polls the same window (its watermark holds until the step succeeds) and
# gold's upsert is keyed on externalId. Not on push, which writes to clear-api.
GX_RETRY_POLICY = dg.RetryPolicy(max_retries=2, delay=30, backoff=dg.Backoff.EXPONENTIAL)

# The only `resolve_group` verdict that retracts. Any other value keeps the
# row, so an unexpected value can never retract (contract: IDMCGXSource).
_RETRACT = "retract"


class _IdConflict(Exception):
    """createSignal answered CONFLICT: the minted id is held by another
    (source, externalId). No retry fixes it; `_push` counts it as `conflict`."""


def _s3():
    return lake.s3_client(), settings.s3_bucket


def _district_key(geoparsed: dict | None) -> str | None:
    """Heuristic district proxy from the geoparser's display_name — see the
    module docstring's simplifications note. None when nothing geoparsed."""
    if not geoparsed or not geoparsed.get("display_name"):
        return None
    parts = [p.strip() for p in geoparsed["display_name"].split(",") if p.strip()]
    return parts[1] if len(parts) > 1 else (parts[0] if parts else None)


def _has_location(signal_input: dict) -> bool:
    """True iff the create input carries any location anchor clear-api or the drain can place it from:
    sources anchor differently (ACLED lat/lng, Dataminr geoparse, DTM Flash Alerts the country only)."""
    return bool(
        signal_input.get("locationId")
        or (signal_input.get("lat") is not None and signal_input.get("lng") is not None)
        or signal_input.get("geoparsedData")
        or signal_input.get("countryIds")
    )


def _already_synced(polled_hash: str | None, gold_hash: str | None, pushed_state: str | None) -> bool:
    """True iff gold holds this hash AND Postgres received it. Either check
    alone misses a revert after a failed push (h1 -> h2, push fails -> h1)."""
    return (
        polled_hash is not None
        and gold_hash == polled_hash
        and (pushed_state or "").startswith(f"{polled_hash}|")
    )


# Sources whose gx DAG includes the ingestion router (C-1445 slice 3). Scoped
# per source during rollout — the `_route` asset + event-branch gate are added
# only for these; all other sources keep the plain silver → reconcile path.
# NOTE: `iom_dtm_flash_alerts` is deliberately EXCLUDED until its displacement-flows
# integration lands — do not add it here before then.
ROUTER_SOURCES: frozenset[str] = frozenset({"sudan_witness", "reliefweb"})


def build_gx_source_assets(source: GXSource) -> list:
    """Return one source's full GX-gated defs: [9 assets (10 with ``extract``), 6 checks, 1 job,
    + a poll sensor when the source sets ``poll_interval_minutes``]."""
    src = source.source
    group = f"{src}_gx"
    # Ingestion router (C-1445 slice 3) is wired per source during rollout: only a
    # source in `ROUTER_SOURCES` gets the `_route` asset + event-branch gate; every
    # other source keeps the plain silver → reconcile wiring, unchanged.
    router_on = src in ROUTER_SOURCES

    # ══════════════════════════════════════════════════════════════════════
    # Bronze: raw records, untouched. GX-gated on shape before anything reads it.
    # ══════════════════════════════════════════════════════════════════════
    content_hash = getattr(source, "content_hash", None)
    # Optional raw-blob format and provenance sidecar (INSO: `.eml` + IMAP
    # uid/folder/auth). Without them a blob is JSON with no sidecar.
    raw_ext, raw_content_type = getattr(source, "raw_format", ("json", "application/json"))
    sidecar = getattr(source, "sidecar", None)
    # Optional quarantine hook: a record it rejects at bronze, or one whose
    # `parse`/`to_silver_inputs` raises `Quarantined` at silver, goes to
    # `quarantine/<source>/` with its reason instead of failing the batch, and
    # the blocking `quarantine_empty` check turns the run red.
    quarantine_reason = getattr(source, "quarantine_reason", None)
    # Optional fan-out: one record -> several signals (INSO: one email, N incidents).
    to_silver_inputs = getattr(source, "to_silver_inputs", None)
    # Optional LLM stage between bronze and silver (INSO), see the docstring.
    extract = getattr(source, "extract", None)
    if extract is not None and to_silver_inputs is None:
        raise TypeError(f"{src}: `extract` needs `to_silver_inputs` to receive its answer")

    def _quarantine(s3, bucket: str, key: str, body: bytes, meta: dict, reason: str, stage: str) -> str:
        """Same layout as bronze under `quarantine/`, the reason in the sidecar."""
        q_key = key.replace("raw/", "quarantine/", 1)
        lake.write_raw(s3, bucket, q_key, body, raw_content_type)
        lake.write_json(s3, bucket, lake.sidecar_key(q_key), {**meta, "reason": reason, "stage": stage})
        return q_key

    def _quarantine_record(context, s3, bucket: str, bronze_row: dict, raw: bytes, e: Quarantined, stage: str) -> None:
        if quarantine_reason is None:
            raise e
        meta = lake.read_json(s3, bucket, lake.sidecar_key(bronze_row["s3Key"])) or {}
        q_key = _quarantine(s3, bucket, bronze_row["s3Key"], raw, meta, str(e), stage)
        context.log.warning("[%s %s] quarantined %s: %s", src, stage, q_key, e)

    @dg.asset(
        name=f"{src}_bronze",
        group_name=group,
        description=f"Poll {src}, write each raw record to S3 bronze (unchanged from production's raw_{src}).",
        retry_policy=GX_RETRY_POLICY,
    )
    def _bronze(context: dg.AssetExecutionContext) -> pd.DataFrame:
        poll_started = datetime.now(UTC)
        since = source.last_synced()
        records = source.poll(since)
        context.log.info("[%s bronze] %d records fetched", src, len(records))

        if not records:
            context.add_output_metadata({"records_fetched": 0, "quarantined": 0})
            return pd.DataFrame(columns=_BRONZE_COLUMNS)

        s3, bucket = _s3()
        rows: list[dict] = []
        written = failed = quarantined = 0
        for record in records:
            # Bound here so a failure can name the record even when it is
            # `external_id` or `raw_key` itself that raised.
            ext_id = key = None
            try:
                ext_id = source.external_id(record)
                pub_at = source.published_at(record)
                # Per-revision key: the stored rawS3Key moves only when _push
                # lands the revision, so drains never read a newer blob.
                revision = content_hash(record) if content_hash is not None else None
                key = lake.raw_key(src, pub_at, ext_id, revision=revision, ext=raw_ext)
                meta = sidecar(record) if sidecar is not None else None
                reason = quarantine_reason(record) if quarantine_reason is not None else None
                if reason:
                    q_key = _quarantine(s3, bucket, key, source.raw_bytes(record), meta or {}, reason, "bronze")
                    context.log.warning("[%s bronze] quarantined %s: %s", src, q_key, reason)
                    quarantined += 1
                    continue
                lake.write_raw(s3, bucket, key, source.raw_bytes(record), raw_content_type)
                if meta is not None:
                    lake.write_json(s3, bucket, lake.sidecar_key(key), meta)
                rows.append({"externalId": ext_id, "publishedAt": pub_at, "s3Key": key})
                written += 1
            except Exception as exc:
                # A bare "failed to write a record" left the 2026-12-02 S3
                # outage untraceable (clear #1833, as #1821 for signals).
                http_status = None
                response = getattr(exc, "response", None)
                if isinstance(response, dict):
                    http_status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                context.log.exception(
                    "[%s bronze] failed to write a record (external_id=%s key=%s http_status=%s)",
                    src, ext_id, key, http_status,
                )
                failed += 1

        # Skip rows Postgres already holds unchanged (their blob was rewritten
        # above with identical content, at the same per-revision key).
        skipped = 0
        if content_hash is not None and rows:
            polled_hash = {source.external_id(r): content_hash(r) for r in records}
            stored = iceberg_signals.sync_hashes(
                iceberg_signals.get_signals_table(src), [r["externalId"] for r in rows]
            )
            kept = []
            for row in rows:
                if _already_synced(polled_hash.get(row["externalId"]), *stored.get(row["externalId"], (None, None))):
                    skipped += 1
                else:
                    kept.append(row)
            rows = kept

        # Same clean-batch-only watermark advance as production's factory.py:
        # a partial failure holds it so the next poll retries the window. Last,
        # so a step that raises above (e.g. the Iceberg read) holds it too.
        if failed == 0:
            source.set_watermark(poll_started)
        else:
            context.log.warning("[%s bronze] %d record(s) failed — watermark held for retry", src, failed)

        context.add_output_metadata({
            "records_fetched": len(records), "written": written, "failed": failed,
            "skipped_unchanged": skipped, "quarantined": quarantined,
        })
        return pd.DataFrame(rows, columns=_BRONZE_COLUMNS)

    # ══════════════════════════════════════════════════════════════════════
    # Extract (optional): the LLM answer per record, stored once per version.
    # ══════════════════════════════════════════════════════════════════════
    extract_assets: list = []
    if extract is not None:
        @dg.asset(
            name=f"{src}_extract",
            group_name=group,
            ins={"bronze_df": dg.AssetIn(key=f"{src}_bronze")},
            description=f"LLM extraction of {src} bronze records, stored per prompt version under S3 extracted/.",
        )
        def _extract(context: dg.AssetExecutionContext, bronze_df: pd.DataFrame) -> pd.DataFrame:
            columns = [*_BRONZE_COLUMNS, "extractionKey"]
            if bronze_df.empty:
                context.add_output_metadata({"extracted": 0, "reused": 0, "quarantined": 0})
                return pd.DataFrame(columns=columns)
            s3, bucket = _s3()
            rows: list[dict] = []
            extracted = reused = quarantined = 0
            for bronze_row in bronze_df.to_dict("records"):
                key = lake.raw_key(
                    src, bronze_row["publishedAt"], bronze_row["externalId"],
                    layer="extracted", revision=source.extraction_version,
                )
                if lake.read_json(s3, bucket, key) is not None:
                    reused += 1
                else:
                    raw = s3.get_object(Bucket=bucket, Key=bronze_row["s3Key"])["Body"].read()
                    try:
                        answer = extract(source.parse(raw))
                    except Quarantined as e:
                        _quarantine_record(context, s3, bucket, bronze_row, raw, e, "extract")
                        quarantined += 1
                        continue
                    lake.write_json(s3, bucket, key, answer)
                    extracted += 1
                rows.append({**bronze_row, "extractionKey": key})
            context.add_output_metadata({"extracted": extracted, "reused": reused, "quarantined": quarantined})
            return pd.DataFrame(rows, columns=columns)

        extract_assets.append(_extract)

    # ══════════════════════════════════════════════════════════════════════
    # Silver: cleansed, normalized, ONE row per record. No clear-api write.
    # ══════════════════════════════════════════════════════════════════════
    @dg.asset(
        name=f"{src}_silver",
        group_name=group,
        ins={"bronze_df": dg.AssetIn(key=f"{src}_extract" if extract is not None else f"{src}_bronze")},
        description=f"Normalize + geo-enrich {src} bronze rows (no clear-api write); write cleansed records to S3 silver.",
    )
    def _silver(context: dg.AssetExecutionContext, bronze_df: pd.DataFrame) -> pd.DataFrame:
        if bronze_df.empty:
            return pd.DataFrame(columns=_SILVER_COLUMNS)

        source_id = source.api_source_id()
        s3, bucket = _s3()

        # (bronze row, signal input, row externalId) per silver row. A fan-out
        # row is keyed by its own signal's externalId, not the record's.
        silver_inputs: list[tuple[dict, dict, str]] = []
        seen: set[str] = set()
        quarantined = 0
        for bronze_row in bronze_df.to_dict("records"):
            raw = s3.get_object(Bucket=bucket, Key=bronze_row["s3Key"])["Body"].read()
            try:
                record = source.parse(raw)
                if to_silver_inputs is None:
                    batch = [(source.to_silver_input(record, source_id), bronze_row["externalId"])]
                else:
                    args = (lake.read_json(s3, bucket, bronze_row["extractionKey"]),) if extract is not None else ()
                    batch = [(si, si["externalId"]) for si in to_silver_inputs(record, source_id, *args)]
                    duplicates = sorted({ext_id for _, ext_id in batch} & seen)
                    if duplicates:
                        raise Quarantined(f"externalId(s) {duplicates} already produced in this batch")
            except Quarantined as e:
                _quarantine_record(context, s3, bucket, bronze_row, raw, e, "silver")
                quarantined += 1
                continue
            seen.update(ext_id for _, ext_id in batch)
            silver_inputs.extend((bronze_row, signal_input, ext_id) for signal_input, ext_id in batch)

        rows: list[dict] = []
        id_failed = 0
        for bronze_row, signal_input, ext_id in silver_inputs:
            try:
                sid = mint(signal_input.get("externalId"), source.id_prefix)
            except InvalidExternalId:
                # TODO(#1491): only this row fails, and it is lost: the
                # watermark already moved on. Decide between quarantine and a
                # GX row-level gate (an unprefixed id is a connector bug).
                context.log.exception("[%s silver] %s gets no Signal id — dropped", src, ext_id)
                id_failed += 1
                continue
            signal_input["rawS3Key"] = bronze_row["s3Key"]
            # Silver's output is a source-agnostic IntakeRecord (C-1445 §3), the
            # shared artifact the router forks on. The event branch gets the
            # clear-api input back via `to_signal_input()`; V0 retains
            # `signal_input` verbatim, so everything below is byte-identical.
            intake = IntakeRecord.from_signal_input(
                signal_input, external_id=ext_id, source=src,
                published_at=bronze_row["publishedAt"],
            )
            signal_input = intake.to_signal_input()

            key = lake.raw_key(src, bronze_row["publishedAt"], ext_id, layer="silver")
            lake.write_json(s3, bucket, key, {**signal_input, "id": sid})

            rows.append({
                "externalId": ext_id,
                "signalId": sid,
                "publishedAt": bronze_row["publishedAt"],
                "title": intake.title,
                "description": intake.lead,
                "severity": intake.severity,
                "lat": intake.lat,
                "lng": intake.lng,
                "geoparsedData": intake.geoparsed_data,
                "signalInput": signal_input,
                # Document segment's envelope (chunks / images / pre-decided route),
                # carried in a column OF ITS OWN — never inside `signalInput`, which
                # is the stripped clear-api input the event/gold/push path reads.
                # `_route`/`_context` restore it via `apply_envelope`. None for a
                # routed signal (not pre_routed), so existing sources are unchanged.
                "envelope": intake.envelope_payload() if intake.pre_routed else None,
            })

        context.add_output_metadata({"rows": len(rows), "quarantined": quarantined, "id_failed": id_failed})
        if not rows:
            return pd.DataFrame(columns=_SILVER_COLUMNS)
        df = pd.DataFrame(rows)
        # Mixed int/None would infer float64, turning unknown severity into NaN:
        # classify_signal rejects it and `_match` counts it as a known value.
        df["severity"] = pd.Series([r["severity"] for r in rows], dtype=object)
        return df

    # ══════════════════════════════════════════════════════════════════════
    # Reconcile: decide which rows in each supersession group survive, across
    # the WHOLE gold table rather than just this batch. Optional per source.
    # ══════════════════════════════════════════════════════════════════════
    def _group_hooks():
        """Both supersession hooks, or None. All-or-nothing: one alone can't
        produce a verdict, and half-running silently is worse than not running."""
        hooks = tuple(getattr(source, name, None)
                      for name in ("group_member", "resolve_group"))
        return hooks if all(hooks) else None

    @dg.asset(
        name=f"{src}_route",
        group_name=group,
        ins={"silver_df": dg.AssetIn(key=f"{src}_classify")},
        description=(
            "Ingestion router (C-1445 §4): per-item occurrence/analysis labels on the "
            "intake record — the fork point between the event and context branches. Adds "
            "`occurrence`/`analysis`/`routeDecidedBy` and passes EVERY row through (the "
            "context branch, slice 4, reads the analysis rows). The event-branch gate "
            "lives in `_reconcile` and is SHADOW by default (settings.router_gate_active). "
            "A router failure fails safe to occurrence=True so a Jev/LLM outage never "
            "breaks ingestion."
        ),
    )
    def _route(context: dg.AssetExecutionContext, silver_df: pd.DataFrame) -> pd.DataFrame:
        df = silver_df.copy()
        if df.empty:
            df["occurrence"] = pd.Series(dtype=bool)
            df["analysis"] = pd.Series(dtype=bool)
            df["routeDecidedBy"] = pd.Series(dtype=object)
            return df
        try:
            llm = make_llm_provider("signal")
        except Exception:  # noqa: BLE001 — provider construction must not break ingest
            context.log.warning(
                "[%s route] LLM provider unavailable — Gate 3 (LLM) will be skipped "
                "and abstained items fail safe to occurrence", src, exc_info=True,
            )
            llm = None
        metrics = RouterMetrics()
        occ, ana, by, errors = [], [], [], 0
        for row in df.to_dict("records"):
            ext_id = row.get("externalId")
            try:
                rec = IntakeRecord.from_signal_input(
                    row["signalInput"], external_id=ext_id,
                    source=src, published_at=row.get("publishedAt"),
                )
                # `_classify` ran before the router, so the classified event type is
                # on the row — fold it onto the record (from_signal_input leaves it
                # None) so it is on the routing surface AND carried to the context
                # branch. A common field, extracted once, shared by both branches.
                rec.event_type = row.get("eventType")
                # Restore the document envelope (dropped from `signalInput`): a
                # pre-routed segment then short-circuits the gate cascade to its
                # carried occurrence/analysis decision. No-op for a signal row.
                rec.apply_envelope(row.get("envelope"))
                d = route(rec, llm=llm, metrics=metrics)
                occ.append(d.occurrence)
                ana.append(d.analysis)
                by.append(d.decided_by)
            except Exception as exc:  # noqa: BLE001 — shadow router must never break ingest
                # Fail safe: keep in the event branch (today's path), but record the
                # cause and the item so a systematic failure (bad input, broken
                # provider, code bug) is diagnosable, not just a bare counter.
                context.log.warning(
                    "[%s route] routing failed for externalId=%s (%s: %s) — defaulting to occurrence",
                    src, ext_id, type(exc).__name__, exc,
                )
                occ.append(True)
                ana.append(False)
                by.append("error")
                errors += 1
        df["occurrence"] = occ
        df["analysis"] = ana
        df["routeDecidedBy"] = by
        analysis_only = int(((~df["occurrence"]) & df["analysis"]).sum())
        neither = int(((~df["occurrence"]) & (~df["analysis"])).sum())
        context.add_output_metadata({
            "rows": len(df),
            "occurrence": int(df["occurrence"].sum()),
            "analysis": int(df["analysis"].sum()),
            "analysis_only": analysis_only,
            "neither": neither,
            "router_errors": errors,
            "llm_fallback_rate": round(metrics.llm_fallback_rate, 4),
        })
        context.log.info(
            "[%s route] rows=%d occurrence=%d analysis=%d analysis_only=%d neither=%d "
            "errors=%d llm_fallback_rate=%.3f",
            src, len(df), int(df["occurrence"].sum()), int(df["analysis"].sum()),
            analysis_only, neither, errors, metrics.llm_fallback_rate,
        )
        return df

    @dg.asset(
        name=f"{src}_context",
        group_name=group,
        ins={"route_df": dg.AssetIn(key=f"{src}_route")},
        description=(
            "Context branch (C-1445 slice 4): analysis-/both-labelled intake records "
            "are mapped straight into the knowledgebase — text = title + lead, "
            "locations and event span reused from the record (no re-parse, no "
            "re-extract) — and embedded. A leaf off `_route`, parallel to the event "
            "branch: a `both` row stays in `_reconcile` too, so it lands in context "
            "AND events off the one record. SHADOW by default "
            "(settings.router_context_active): counts what it WOULD ingest and writes "
            "nothing (no embedding cost, no clear-api mutation)."
        ),
    )
    def _context(context: dg.AssetExecutionContext, route_df: pd.DataFrame) -> dg.MaterializeResult:
        active = settings.router_context_active
        mode = "active" if active else "shadow"
        if route_df.empty or "analysis" not in route_df.columns:
            return dg.MaterializeResult(metadata={"analysis_rows": 0, "ingested": 0, "mode": mode})

        analysis_df = route_df[route_df["analysis"].fillna(False)].copy()
        n = len(analysis_df)
        both = int((analysis_df["occurrence"].fillna(False) & analysis_df["analysis"]).sum()) if n else 0

        if not active:
            if n:
                context.log.info(
                    "[%s context] router context SHADOW — would ingest %d analysis row(s) "
                    "(%d both) into the knowledgebase (none written)", src, n, both,
                )
            return dg.MaterializeResult(
                metadata={"analysis_rows": n, "both_rows": both, "ingested": 0, "mode": "shadow"},
            )

        # Lazy imports: keep the knowledgebase module and the embedding client out
        # of the gx import graph (and off the shadow path) — built only when the
        # context write is actually enabled for this source.
        from clear_pipeline.defs.knowledgebase.router_context import ingest_intake_records
        from clear_pipeline.providers.embedding import make_embedding_provider

        records = []
        for row in analysis_df.to_dict("records"):
            rec = IntakeRecord.from_signal_input(
                row["signalInput"], external_id=row.get("externalId"),
                source=src, published_at=row.get("publishedAt"),
            )
            # Classified before the fork (see `_route`) — carry it to the KB chunk.
            rec.event_type = row.get("eventType")
            # Restore the document envelope so `ingest_intake_records` embeds the
            # carried chunks (no re-parse) and figure capture sees `rec.images`.
            rec.apply_envelope(row.get("envelope"))
            records.append(rec)
        summary = ingest_intake_records(records, embedder=make_embedding_provider(), log=context.log)
        context.log.info(
            "[%s context] router context ACTIVE — ingested %d/%d analysis row(s) into the "
            "knowledgebase (chunks_inserted=%d skipped=%d failed=%d figures_merged=%d "
            "countries_aggregated=%d)",
            src, summary["records_ingested"], n, summary["chunks_inserted"],
            summary["skipped"], summary["failed"], summary["figures_merged"],
            summary["countries_aggregated"],
        )
        return dg.MaterializeResult(
            metadata={
                "analysis_rows": n,
                "both_rows": both,
                "ingested": summary["records_ingested"],
                "chunks_inserted": summary["chunks_inserted"],
                "skipped": summary["skipped"],
                "failed": summary["failed"],
                "figures_captured": summary["figures_captured"],
                "figures_merged": summary["figures_merged"],
                "datapoints_extracted": summary["datapoints_extracted"],
                "countries_aggregated": summary["countries_aggregated"],
                "mode": "active",
            },
        )

    @dg.asset(
        name=f"{src}_reconcile",
        pool=gold_pool(src),
        group_name=group,
        ins={"silver_df": dg.AssetIn(key=f"{src}_route" if router_on else f"{src}_classify")},
        description=(
            "Resolve supersession groups against the whole gold table (not just this "
            "batch); drop superseded rows and flag retractions. Pass-through if the "
            "source defines no group hooks."
        ),
    )
    def _reconcile(context: dg.AssetExecutionContext, silver_df: pd.DataFrame) -> pd.DataFrame:
        """Sits after `_classify`/`_route` and before `_geo`/`_match`: a retracted or
        superseded row must never reach `_match`, which would fold it into event
        severity/casualties totals. Classification runs upstream now (C-1445 slice 4),
        but reconcile does not touch the classifier's inputs, so dropping a row here
        after it was classified is only a few wasted Jev calls, never a wrong label.
        Gold is read by plain call, not an `AssetIn` on `<source>_gold`: gold depends
        on this asset, so that would be a cycle (same as `_load_open_gold_event_ids`)."""
        df = silver_df.copy()
        # Ingestion-router gate (C-1445 slice 3): the event branch processes only
        # occurrence/both rows. SHADOW by default — log what WOULD drop but keep
        # every row, so nothing changes until settings.router_gate_active flips on
        # (per source). Analysis rows now have a home — the `_context` branch (slice
        # 4) — so enable settings.router_context_active for the source FIRST, else
        # dropped analysis-only rows reach neither branch (see _check_router_rollout).
        if "occurrence" in df.columns and not df.empty:
            would_drop = int((~df["occurrence"]).sum())
            if settings.router_gate_active:
                if would_drop:
                    context.log.info(
                        "[%s reconcile] router gate ACTIVE — dropped %d non-occurrence row(s)",
                        src, would_drop,
                    )
                df = df[df["occurrence"]].copy()
            elif would_drop:
                context.log.info(
                    "[%s reconcile] router gate SHADOW — would drop %d non-occurrence row(s) (kept)",
                    src, would_drop,
                )
        hooks = _group_hooks()
        if df.empty or hooks is None:
            # Every row survives; `_match` still reads `groupKey`/`retracted`.
            df["groupKey"] = [None] * len(df)
            df["retracted"] = [False] * len(df)
            return df
        group_member, resolve_group = hooks

        # ── Batch side: one member per silver row that's in a group ───────
        batch_members: dict[str, dict] = {}
        # Every batch row's fresh signalInput, grouped or not: RETRACT rows
        # skip `_gold`'s overwrite, so the gold-side loop below is the only
        # place their stored content gets refreshed.
        batch_signal_inputs: dict[str, Any] = {row.externalId: row.signalInput for row in df.itertuples()}
        for row in df.itertuples():
            member = group_member(row.externalId, (row.signalInput or {}).get("rawData"))
            if member is not None:
                batch_members[row.externalId] = member

        if not batch_members:
            df["groupKey"] = [None] * len(df)
            df["retracted"] = [False] * len(df)
            context.add_output_metadata({"rows_in": len(df), "rows_out": len(df), "groups": 0})
            return df

        # ── Gold side: every stored row in a group this poll touched, so a
        # row superseded by a later poll is revisited, not judged batch-only.
        signals_table = iceberg_signals.get_signals_table(src)
        touched = sorted({m["groupKey"] for m in batch_members.values()})
        gold_rows = iceberg_signals.signals_in_groups(signals_table, touched)

        members_by_group: dict[str, list[dict]] = {}
        for member in batch_members.values():
            members_by_group.setdefault(member["groupKey"], []).append(member)
        for gold_row in gold_rows:
            # Rows on both sides use the freshly polled batch copy (role may be revised).
            if gold_row["externalId"] in batch_members:
                continue
            member = group_member(gold_row["externalId"], (gold_row["signalInput"] or {}).get("rawData"))
            if member is not None:
                members_by_group.setdefault(member["groupKey"], []).append(member)

        verdicts: dict[str, str] = {}
        for members in members_by_group.values():
            verdicts.update(resolve_group(members))

        # ── Apply to gold: flip `retracted` and, independently, refresh content
        # whenever the row is in this batch. RETRACT rows skip `_gold`'s
        # overwrite, so otherwise their stored rawData freezes and a later poll
        # that doesn't re-send them resolves the group from a stale role.
        # Refresh even without a flip: a retracted row can still be revised.
        changed: list[dict] = []
        for gold_row in gold_rows:
            ext_id = gold_row["externalId"]
            should_retract = verdicts.get(ext_id) == _RETRACT
            fresh_signal_input = batch_signal_inputs.get(ext_id)
            retracted_changed = bool(gold_row.get("retracted")) != should_retract
            if not retracted_changed and fresh_signal_input is None:
                continue
            # upsert_signals replaces the whole row: write back the full gold
            # row, never a sparse patch (it would blank the other columns).
            if fresh_signal_input is not None:
                gold_row["signalInput"] = fresh_signal_input
            gold_row["retracted"] = should_retract
            changed.append(gold_row)
        if changed:
            # `_push` sends the flips: they change the row's sync_state.
            iceberg_signals.upsert_signals(signals_table, changed)

        # ── Apply to the batch: drop superseded rows rather than store them as
        # retracted; absent from gold, they have nothing to correct downstream.
        keep_mask = [verdicts.get(ext_id) != _RETRACT for ext_id in df["externalId"]]
        df["groupKey"] = [
            (batch_members[ext_id]["groupKey"] if ext_id in batch_members else None)
            for ext_id in df["externalId"]
        ]
        df["retracted"] = [False] * len(df)
        kept = df[keep_mask].reset_index(drop=True)

        context.add_output_metadata({
            "rows_in": len(df),
            "rows_out": len(kept),
            "groups": len(members_by_group),
            "batch_rows_superseded": int(len(df) - len(kept)),
            "gold_rows_retracted": sum(1 for r in changed if r["retracted"]),
            "gold_rows_unretracted": sum(1 for r in changed if not r["retracted"]),
        })
        return kept

    # ══════════════════════════════════════════════════════════════════════
    # Silver -> Gold business logic. Pure transforms, source-agnostic from
    # here on — nothing below reads or writes clear-api except `_push`.
    # ══════════════════════════════════════════════════════════════════════
    # Optional per-source classifier (INSO: the shared prompt). It
    # owns severity too: its answer replaces the silver severity, in the row
    # and in the signalInput `_push` sends. Without it, Jev classifies.
    # Relevance and type stay in gold: the shared drain re-classifies every
    # pushed signal with Jev, and Jev's answer decides the event.
    source_classify = getattr(source, "classify", None)

    @dg.asset(
        name=f"{src}_classify",
        group_name=group,
        ins={"silver_df": dg.AssetIn(key=f"{src}_silver")},
        description=(
            "Relevance + event type (classify_signal, or the source's classify hook) — "
            "pure transform over silver. Runs BEFORE the router (C-1445 slice 4): "
            "`event_type` is a common per-item field both branches need, so it is "
            "extracted once here and folded onto the intake record the router forks on "
            "(the context branch would otherwise have no event type). Classifying "
            "pre-reconcile means a few soon-superseded rows are classified too; the "
            "result for surviving rows is identical (reconcile does not change the "
            "classifier's inputs)."
        ),
    )
    def _classify(context: dg.AssetExecutionContext, silver_df: pd.DataFrame) -> pd.DataFrame:
        df = silver_df.copy()
        if df.empty:
            df["relevanceScore"] = pd.Series(dtype=float)
            df["eventType"] = pd.Series(dtype=object)
            df["glideCode"] = pd.Series(dtype=object)
            return df

        relevances, types, glides, severities, signal_inputs = [], [], [], [], []
        for row in df.to_dict("records"):
            if source_classify is None:
                c = classify_signal(title=row["title"], description=row["description"], source_severity=row["severity"])
            else:
                c = source_classify(row)
                severities.append(c.severity)
                signal_inputs.append({**row["signalInput"], "severity": c.severity})
            relevances.append(c.relevance)
            types.append(c.type_level_2)
            glides.append(c.disaster_types[0] if c.disaster_types else "ot")
        df["relevanceScore"] = relevances
        df["eventType"] = types
        df["glideCode"] = glides
        if source_classify is not None:
            df["severity"] = pd.Series(severities, index=df.index, dtype=object)
            df["signalInput"] = pd.Series(signal_inputs, index=df.index, dtype=object)
        context.add_output_metadata({"rows": len(df)})
        return df

    @dg.asset(
        name=f"{src}_geo",
        group_name=group,
        ins={"classify_df": dg.AssetIn(key=f"{src}_reconcile")},
        description="Heuristic district key from the geoparser's display_name — see factory.py's module docstring.",
    )
    def _geo(context: dg.AssetExecutionContext, classify_df: pd.DataFrame) -> pd.DataFrame:
        df = classify_df.copy()
        if df.empty:
            df["districtKey"] = pd.Series(dtype=object)
            return df
        df["districtKey"] = df["geoparsedData"].map(_district_key)
        unresolved = int(df["districtKey"].isna().sum())
        context.add_output_metadata({"rows": len(df), "unresolved_district": unresolved})
        return df

    def _load_open_gold_event_ids(now: datetime) -> dict[tuple[str, str], str]:
        """eventId of the current-version gold event (Iceberg, §6) still
        inside the active window, keyed by (districtKey, eventType). Rows
        outside the window are excluded — a new signal in that district+type
        starts a fresh event, same semantics as production's active-events
        cache. Only the id is needed here; `_match` re-reads the full
        current row itself when it actually merges into one."""
        cutoff = now - timedelta(days=ACTIVE_EVENTS_WINDOW_DAYS)
        events_table = iceberg_events.get_events_table(src)
        current_df = iceberg_events.current_events_df(events_table)
        open_event_ids: dict[tuple[str, str], str] = {}
        for row in current_df.to_dict("records"):
            try:
                last_touched = datetime.fromisoformat(str(row["lastSignalCreatedAt"]).replace("Z", "+00:00"))
                if last_touched.tzinfo is None:
                    # Some sources (e.g. ACLED's event_date) are date-only,
                    # no offset — treat as UTC like the rest of the pipeline.
                    last_touched = last_touched.replace(tzinfo=UTC)
            except (KeyError, ValueError, AttributeError, TypeError):
                continue
            if last_touched < cutoff:
                continue
            district, event_type = row.get("districtKey"), row.get("eventType")
            if district and event_type:
                open_event_ids[(district, event_type)] = row["eventId"]
        return open_event_ids

    @dg.asset(
        name=f"{src}_temporal",
        group_name=group,
        ins={"geo_df": dg.AssetIn(key=f"{src}_geo")},
        description="Tag new-vs-merged against gold events still inside the active window (S3, not clear-api).",
    )
    def _temporal(context: dg.AssetExecutionContext, geo_df: pd.DataFrame) -> pd.DataFrame:
        df = geo_df.copy()
        if df.empty:
            df["eventId"] = pd.Series(dtype=object)
            df["matchOutcome"] = pd.Series(dtype=object)
            return df

        now = datetime.now(UTC)
        open_event_ids = _load_open_gold_event_ids(now)
        # Batch-local: two new signals landing in the same (district, type)
        # this run join the same fresh event, not two separate ones.
        batch_new: dict[tuple[str, str], str] = {}

        event_ids, outcomes = [], []
        for row in df.itertuples():
            key = (row.districtKey, row.eventType)
            if row.districtKey is None or row.eventType is None:
                event_ids.append(str(uuid.uuid4()))
                outcomes.append("new_event")
                continue
            existing_id = open_event_ids.get(key)
            if existing_id:
                event_ids.append(existing_id)
                outcomes.append("merged")
            elif key in batch_new:
                event_ids.append(batch_new[key])
                outcomes.append("merged")
            else:
                new_id = str(uuid.uuid4())
                batch_new[key] = new_id
                event_ids.append(new_id)
                outcomes.append("new_event")
        df["eventId"] = event_ids
        df["matchOutcome"] = outcomes
        merged_ratio = (df["matchOutcome"] == "merged").mean() if len(df) else 0.0
        context.add_output_metadata({"rows": len(df), "merged_ratio": round(float(merged_ratio), 3)})
        return df

    @dg.asset(
        name=f"{src}_match",
        group_name=group,
        ins={"temporal_df": dg.AssetIn(key=f"{src}_temporal")},
        description="Create-or-merge into a gold-shaped Event (in-memory) — no S3/clear-api write yet.",
    )
    def _match(context: dg.AssetExecutionContext, temporal_df: pd.DataFrame) -> list[dict]:
        df = temporal_df
        if df.empty:
            return []

        now_iso = datetime.now(UTC).isoformat()
        events_table = iceberg_events.get_events_table(src)
        bundles: dict[str, dict] = {}

        for row in df.sort_values("publishedAt").itertuples():
            bundle = bundles.get(row.eventId)
            if bundle is None:
                existing = (
                    iceberg_events.current_event(events_table, row.eventId)
                    if row.matchOutcome == "merged" else None
                )
                bundle = existing or {
                    "eventId": row.eventId,
                    "districtKey": row.districtKey,
                    "eventType": row.eventType,
                    "glideCode": row.glideCode,
                    "title": row.title,
                    "description": row.description,
                    "severity": row.severity,  # null when unknown — not an invented floor
                    "casualties": None,
                    "signalIds": [],
                    "startedAt": row.publishedAt,
                    "firstSignalCreatedAt": row.publishedAt,
                }
                bundles[row.eventId] = bundle
            else:
                # Merge-in-batch: latest signal's title/description wins (no
                # LLM rewrite this pass — see module docstring).
                bundle["title"] = row.title or bundle["title"]
                bundle["description"] = row.description or bundle["description"]

            bundle["signalIds"] = list({*bundle["signalIds"], row.signalId})
            # Highest known severity across the bundle's signals; stays null while
            # every contributing signal's severity is unknown (no invented floor).
            _sevs = [s for s in (bundle["severity"], row.severity) if s is not None]
            bundle["severity"] = max(_sevs) if _sevs else None
            bundle["lastSignalCreatedAt"] = row.publishedAt
            bundle.setdefault("newSignalRows", []).append({
                "externalId": row.externalId,
                "signalId": row.signalId,
                "eventId": row.eventId,
                "relevanceScore": row.relevanceScore,
                "eventType": row.eventType,
                "districtKey": row.districtKey,
                "matchOutcome": row.matchOutcome,
                "createdAt": now_iso,
                "pushedAt": None,
                # Lets a later poll find this row's competitors by group.
                "groupKey": row.groupKey,
                "retracted": row.retracted,
                "signalInput": row.signalInput,
                # Router label carried into gold so `_push` can exclude analysis-only
                # rows cross-run (C-1445 slice 3). None for non-router sources.
                "routeOccurrence": getattr(row, "occurrence", None),
            })
            casualties = (row.signalInput or {}).get("casualties")
            if casualties is not None:
                bundle["casualties"] = (bundle.get("casualties") or 0) + casualties

        context.add_output_metadata({"events": len(bundles), "signals": len(df)})
        return list(bundles.values())

    # ══════════════════════════════════════════════════════════════════════
    # Gold: finished signal + event rows, GX-gated before they're eligible to push.
    # ══════════════════════════════════════════════════════════════════════
    def _key_drift(signals_table, signal_rows: list[dict]) -> tuple[dict, int]:
        """Revised rows whose `(districtKey, eventType)` differs from gold's
        stored copy, as ``{externalId: {field: [stored, new]}}``, plus how many
        revised rows could not be compared (a side unresolved). Detection only:
        clear-api links are sticky, so such a row stays in its old event
        (ADR-0011). An `eventType` change may be classifier noise, not a revision."""
        stored = iceberg_signals.grouping_keys(signals_table, [r["externalId"] for r in signal_rows])
        drift: dict[str, dict] = {}
        unresolved = 0
        for row in signal_rows:
            if row["externalId"] not in stored:
                continue  # new row: nothing to drift from
            old = dict(zip(("districtKey", "eventType"), stored[row["externalId"]], strict=True))
            if None in old.values() or row["districtKey"] is None or row["eventType"] is None:
                unresolved += 1
                continue
            changed = {f: [old[f], row[f]] for f in old if old[f] != row[f]}
            if changed:
                drift[row["externalId"]] = changed
        return drift, unresolved

    @dg.asset(
        name=f"{src}_gold",
        pool=gold_pool(src),
        group_name=group,
        ins={"bundles": dg.AssetIn(key=f"{src}_match")},
        description="Upsert signal rows (Type-1) into Iceberg (§6). Event persistence is stubbed (iceberg_events.py).",
        retry_policy=GX_RETRY_POLICY,
        # Only sources that revise rows in place re-classify a stored row with
        # new content; elsewhere a re-processed row's drift is classifier noise.
        check_specs=[dg.AssetCheckSpec("grouping_key_drift", asset=f"{src}_gold")] if content_hash else [],
    )
    def _gold(context: dg.AssetExecutionContext, bundles: list[dict]):
        if not bundles:
            yield dg.Output(pd.DataFrame(columns=["externalId", "eventId", "severity", "populationAffectedContribution"]))
            if content_hash:
                yield dg.AssetCheckResult(check_name="grouping_key_drift", passed=True, metadata={"drifted": 0})
            return

        events_table = iceberg_events.get_events_table(src)
        signals_table = iceberg_signals.get_signals_table(src)
        signal_rows: list[dict] = []
        new_versions = no_op_versions = 0
        for bundle in bundles:
            # A copy: a retried attempt may get the same input objects back.
            bundle = dict(bundle)
            new_signals = bundle.pop("newSignalRows", [])
            merged = iceberg_events.merge_event(events_table, bundle)
            if merged["version"] != bundle.get("version"):
                new_versions += 1
            else:
                no_op_versions += 1
            for sig_row in new_signals:
                sig_row["populationAffectedContribution"] = None
                sig_row["casualtiesContribution"] = (sig_row["signalInput"] or {}).get("casualties")
                sig_row["severity"] = bundle["severity"]
                signal_rows.append(sig_row)

        # A re-merged signal (matchOutcome="merged") already has a gold row
        # — preserve its push state rather than letting the Type-1 upsert
        # reset an already-pushed signal back to unpushed (re-push loop).
        push_state = iceberg_signals.existing_push_state(
            signals_table, [r["externalId"] for r in signal_rows]
        )
        for sig_row in signal_rows:
            existing = push_state.get(sig_row["externalId"])
            if existing is not None:
                sig_row["pushedAt"] = existing["pushedAt"]
                sig_row["pushedState"] = existing["pushedState"]
        # Read before the upsert overwrites the stored key.
        drift, unresolved = _key_drift(signals_table, signal_rows) if content_hash else ({}, 0)
        for ext_id, changed in drift.items():
            context.log.warning("[%s gold] %s grouping key drifted %s — link kept", src, ext_id, changed)
        iceberg_signals.upsert_signals(signals_table, signal_rows)

        metadata = {
            "events_written": len(bundles), "signals_written": len(signal_rows),
            "event_versions_new": new_versions, "event_versions_unchanged": no_op_versions,
        }
        if content_hash:
            metadata.update({
                "signals_revised": len(push_state),
                "district_drift": sum("districtKey" in c for c in drift.values()),
                "type_drift": sum("eventType" in c for c in drift.values()),
                "drift_unresolved": unresolved,
            })
        yield dg.Output(pd.DataFrame(signal_rows), metadata=metadata)
        if content_hash:
            yield dg.AssetCheckResult(
                check_name="grouping_key_drift",
                passed=not drift,
                # Detection only: nothing is blocked, and type drift may be noise.
                severity=dg.AssetCheckSeverity.WARN,
                metadata={"drifted": len(drift), "rows": dict(list(drift.items())[:50])},
            )

    # ══════════════════════════════════════════════════════════════════════
    # Push: the ONLY stage that writes to clear-api. Incremental — only rows
    # whose sync_state Postgres doesn't hold yet. Signals only — event push
    # is stubbed, see iceberg_events.py's module docstring.
    # ══════════════════════════════════════════════════════════════════════
    content_update_input = getattr(source, "content_update_input", None)
    commit_watermark = getattr(source, "commit_watermark", None)

    def _send_update(row: dict, *, retracted: bool) -> dict:
        return update_signal_content(content_update_input(row["signalInput"], retracted=retracted))

    def _alias(row: dict, postgres_id: str) -> dict | None:
        """The alias to record when Postgres keeps another id for this row:
        a row that predates pipeline ids keeps its Prisma id."""
        if postgres_id == row["signalId"]:
            return None
        return {"signalId": row["signalId"], "externalId": row["signalInput"]["externalId"], "legacyId": postgres_id}

    @dg.asset(
        name=f"{src}_push",
        pool=gold_pool(src),
        group_name=group,
        deps=[f"{src}_gold"],
        description=(
            "Create new gold signals in clear-api; send revisions and retractions for "
            "sources with an update hook. Event push is stubbed (iceberg_events.py)."
        ),
    )
    def _push(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        signals_table = iceberg_signals.get_signals_table(src)
        if commit_watermark is not None:
            # Reaching push means bronze..gold all succeeded; a row whose
            # create fails below is retried from gold, not from the source.
            commit_watermark()
        todo = iceberg_signals.signals_to_sync(signals_table, can_update=content_update_input is not None)

        # Router gate at the materialization boundary (C-1445 slice 3): when active,
        # a gold row the router labelled analysis-only (routeOccurrence is False) is
        # never created — even one stored by an earlier shadow run whose push failed
        # and is only now being retried. The reconcile gate is batch-scoped and would
        # miss such a leftover; `signals_to_sync` scans the whole table, so this is
        # the only place that makes "analysis-only → no Signal" hold across runs.
        if settings.router_gate_active and todo.get("create"):
            kept = [r for r in todo["create"] if r.get("routeOccurrence") is not False]
            dropped = len(todo["create"]) - len(kept)
            if dropped:
                context.log.info(
                    "[%s push] router gate ACTIVE — skipped %d analysis-only gold row(s) (no Signal)",
                    src, dropped,
                )
            todo["create"] = kept

        counts = {
            "created": 0, "updated": 0, "probed": 0, "not_found": 0, "failed": 0, "conflict": 0, "aliased": 0,
        }
        to_upsert: list[dict] = []
        aliases: list[dict] = []
        now_iso = datetime.now(UTC).isoformat()

        for action, rows in todo.items():
            for row in rows:
                state = iceberg_signals.sync_state(row)
                # clear-api's answer, when it reached a row: its `id` is the Postgres id.
                response: dict | None = None
                try:
                    if action == "create":
                        signal_id = row.get("signalId")
                        if not signal_id:
                            raise ValueError("gold row has no signalId")
                        try:
                            with pipeline_run(run_id=dagster_run_id(context)):
                                response = create_signal_for_sync({**row["signalInput"], "id": signal_id})
                        except GraphQLErrors as exc:
                            # From createSignal, CONFLICT means the id belongs to another
                            # (source, externalId). An update's CONFLICT is a concurrent
                            # change, transient, so only this call raises _IdConflict.
                            if "CONFLICT" in exc.codes():
                                raise _IdConflict(exc.messages()) from exc
                            raise
                        sent_hash = (row["signalInput"] or {}).get("contentHash")
                        # get-or-create may return an older row (earlier half-failed
                        # push, or one production created): bring it up to date.
                        if content_update_input is not None and (
                            response.get("contentHash") != sent_hash or response.get("retracted")
                        ):
                            _send_update(row, retracted=False)
                        source.mark_seen(row["externalId"])
                        row["pushedAt"] = now_iso
                        counts["created"] += 1
                    elif action == "update":
                        try:
                            response = _send_update(row, retracted=bool(row.get("retracted")))
                            counts["updated"] += 1
                        except ClearApiNotFound:
                            # Deleted in clear-api (admin delete or DB reset): not re-created.
                            context.log.warning(
                                "[%s push] signal %s not found in clear-api — not re-created",
                                src, row["externalId"],
                            )
                            counts["not_found"] += 1
                    else:  # probe
                        try:
                            # Lands on a row an earlier create left unrecorded.
                            response = _send_update(row, retracted=True)
                        except ClearApiNotFound:
                            pass  # never created — nothing to retract
                        counts["probed"] += 1
                except _IdConflict as exc:
                    context.log.error(
                        "[%s push] signal id of %s is held by another Signal — needs a person, "
                        "retried next poll: %s", src, row["externalId"], exc,
                    )
                    counts["conflict"] += 1
                    continue
                except Exception:
                    context.log.exception(
                        "[%s push] %s of signal %s failed — retried next poll", src, action, row["externalId"]
                    )
                    counts["failed"] += 1
                    continue
                row["pushedState"] = state
                to_upsert.append(row)
                if response is not None and (alias := _alias(row, response["id"])) is not None:
                    aliases.append(alias)

        # Aliases first: a row is marked pushed only once its alias is stored,
        # so a failed write here re-creates it next run and records it again.
        counts["aliased"] = iceberg_signals.upsert_aliases(aliases)
        iceberg_signals.upsert_signals(signals_table, to_upsert)

        context.log.info("[%s push] %s", src, " ".join(f"{k}={v}" for k, v in counts.items()))
        return dg.MaterializeResult(metadata=counts)

    # ══════════════════════════════════════════════════════════════════════
    # GX asset checks — blocking at bronze/silver/gold, observational at
    # classify/geo/temporal. See gx_utils.py's docstring for the split.
    # ══════════════════════════════════════════════════════════════════════
    def _blocking_result(result, **extra) -> dg.AssetCheckResult:
        metadata = {**result.check_metadata(), **extra}
        if result.blocked:
            return dg.AssetCheckResult(passed=False, severity=dg.AssetCheckSeverity.ERROR, metadata=metadata)
        if not result.success:
            return dg.AssetCheckResult(passed=False, severity=dg.AssetCheckSeverity.WARN, metadata=metadata)
        return dg.AssetCheckResult(passed=True, metadata=metadata)

    def _observational_result(result, **extra) -> dg.AssetCheckResult:
        return dg.AssetCheckResult(
            passed=result.success, severity=dg.AssetCheckSeverity.WARN,
            metadata={**result.check_metadata(), **extra},
        )

    @dg.asset_check(asset=_bronze, blocking=True, name="bronze_shape")
    def _bronze_check(df: pd.DataFrame) -> dg.AssetCheckResult:
        import great_expectations as gx  # lazy — heavy import, gx jobs only
        if df.empty:
            # An empty poll is the normal steady state, not a shape defect —
            # skip the row-count gate so a quiet run doesn't fail the job.
            return dg.AssetCheckResult(passed=True, metadata={"row_count": 0, "skipped": "empty poll"})
        result = validate_dataframe(
            df, suite_name=f"{src}_bronze",
            expectations=[
                gx.expectations.ExpectColumnValuesToNotBeNull(column="externalId"),
                gx.expectations.ExpectColumnValuesToNotBeNull(column="publishedAt"),
                gx.expectations.ExpectTableRowCountToBeBetween(min_value=1),
            ],
        )
        return _blocking_result(result)

    @dg.asset_check(asset=_silver, blocking=True, name="silver_completeness")
    def _silver_check(df: pd.DataFrame) -> dg.AssetCheckResult:
        import great_expectations as gx  # lazy — heavy import, gx jobs only
        if df.empty:
            # Every polled row unchanged and skipped at bronze: nothing to validate.
            return dg.AssetCheckResult(passed=True, metadata={"row_count": 0, "skipped": "nothing changed"})
        located = df["signalInput"].map(_has_location)
        result = validate_dataframe(
            df.assign(hasLocation=located), suite_name=f"{src}_silver",
            expectations=[
                gx.expectations.ExpectColumnValuesToNotBeNull(column="title", mostly=0.95),
                # Any unlocated row warns (a location-less signal can't join an event); a majority blocks.
                gx.expectations.ExpectColumnValuesToBeInSet(column="hasLocation", value_set=[True]),
                gx.expectations.ExpectColumnValuesToNotBeNull(column="description", mostly=0.95),
                gx.expectations.ExpectColumnValuesToBeBetween(column="severity", min_value=1, max_value=5),
                gx.expectations.ExpectColumnValuesToBeUnique(column="externalId"),
                gx.expectations.ExpectColumnValuesToBeBetween(column="lat", min_value=-90, max_value=90, mostly=0.99),
                gx.expectations.ExpectColumnValuesToBeBetween(column="lng", min_value=-180, max_value=180, mostly=0.99),
            ],
        )
        return _blocking_result(result, unlocated=df.loc[~located, "externalId"].head(20).tolist())

    @dg.asset_check(asset=_classify, name="classify_populated")
    def _classify_check(df: pd.DataFrame) -> dg.AssetCheckResult:
        import great_expectations as gx  # lazy — heavy import, gx jobs only
        result = validate_dataframe(
            df, suite_name=f"{src}_classify",
            expectations=[gx.expectations.ExpectColumnValuesToNotBeNull(column="relevanceScore")],
        )
        return _observational_result(result)

    @dg.asset_check(asset=_geo, name="geo_resolution_rate")
    def _geo_check(df: pd.DataFrame) -> dg.AssetCheckResult:
        # A source that never geoparses has a structurally-null districtKey:
        # sudan_witness anchors on CIR point coordinates and skips the geoparser
        # by design (build_sudan_witness_signal_input), so `geoparsedData` — and
        # hence districtKey — is always None. That's not a resolution failure, so
        # don't WARN on it: report the row count and move on. `_match` already
        # treats a null districtKey as its own event, so each such signal stands
        # alone (no locality clustering), which is the intended behaviour here.
        if not getattr(source, "resolves_district", True):
            return dg.AssetCheckResult(
                passed=True,
                metadata={"row_count": len(df), "skipped": "source does not resolve districts"},
            )
        import great_expectations as gx  # lazy — heavy import, gx jobs only
        result = validate_dataframe(
            df, suite_name=f"{src}_geo",
            expectations=[gx.expectations.ExpectColumnValuesToNotBeNull(column="districtKey", mostly=0.7)],
        )
        return _observational_result(result)

    @dg.asset_check(asset=_temporal, name="temporal_match_ratio")
    def _temporal_check(df: pd.DataFrame) -> dg.AssetCheckResult:
        import great_expectations as gx  # lazy — heavy import, gx jobs only
        result = validate_dataframe(
            df, suite_name=f"{src}_temporal",
            expectations=[gx.expectations.ExpectColumnValuesToBeInSet(column="matchOutcome", value_set=["new_event", "merged"])],
        )
        merged_ratio = (df["matchOutcome"] == "merged").mean() if len(df) else 0.0
        return _observational_result(result, merged_ratio=round(float(merged_ratio), 3))

    @dg.asset_check(asset=_gold, blocking=True, name="gold_integrity")
    def _gold_check(df: pd.DataFrame) -> dg.AssetCheckResult:
        import great_expectations as gx  # lazy — heavy import, gx jobs only
        result = validate_dataframe(
            df, suite_name=f"{src}_gold",
            expectations=[
                gx.expectations.ExpectColumnValuesToBeBetween(column="severity", min_value=1, max_value=5),
                gx.expectations.ExpectColumnValuesToNotBeNull(column="eventId"),
            ],
        )
        return _blocking_result(result)

    checks = [_bronze_check, _silver_check, _classify_check, _geo_check, _temporal_check, _gold_check]

    if quarantine_reason is not None:
        @dg.asset_check(asset=_push, blocking=True, name="quarantine_empty")
        def _quarantine_check(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
            """Red run when this run quarantined anything. On `_push`, the last
            asset, so the batch's good records still went all the way through:
            blocking here fails the run without holding anything back."""
            counts = {f"{src}_{stage}": 0 for stage in ("bronze", *(["extract"] if extract else []), "silver")}
            for entry in context.instance.all_logs(
                context.run.run_id, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION,
            ):
                materialization = entry.asset_materialization
                key = materialization.asset_key.to_user_string() if materialization else None
                if key in counts and "quarantined" in materialization.metadata:
                    counts[key] = materialization.metadata["quarantined"].value
            total = sum(counts.values())
            return dg.AssetCheckResult(
                passed=total == 0, severity=dg.AssetCheckSeverity.ERROR,
                metadata={"quarantined": total, **{k.removeprefix(f"{src}_"): v for k, v in counts.items()}},
            )

        checks.append(_quarantine_check)

    job = dg.define_asset_job(
        name=f"{src}_gx",
        selection=[_bronze, *extract_assets, _silver, _classify, *([_route, _context] if router_on else []), _reconcile, _geo, _temporal, _match, _gold, _push],
        tags=max_runtime_tags(3600),
    )

    defs = [_bronze, *extract_assets, _silver, _classify, *([_route, _context] if router_on else []), _reconcile, _geo, _temporal, _match, _gold, _push, *checks, job]
    # Only a source whose sole ingestion path is this job gets a trigger (see
    # IDMCGXSource). RUNNING: a fresh sensor name inherits no UI toggle state.
    poll_interval_minutes = getattr(source, "poll_interval_minutes", None)
    if poll_interval_minutes is not None:
        defs.append(build_poll_sensor(
            name=f"{src}_gx_poll_sensor",
            job=job,
            default_interval_minutes=poll_interval_minutes,
            default_status=dg.DefaultSensorStatus.RUNNING,
        ))
    # A source with a fixed cadence (ReliefWeb's weekly document poll) gets a cron
    # schedule instead of a poll sensor. Default STOPPED: the full gx run includes
    # the (unconditional) event push, so it is enabled deliberately — by the
    # operator for the dev-run validation, then for the production cutover.
    schedule_cron = getattr(source, "schedule_cron", None)
    if schedule_cron is not None:
        defs.append(dg.ScheduleDefinition(
            name=f"{src}_gx_schedule",
            job=job,
            cron_schedule=schedule_cron,
            execution_timezone="UTC",
            default_status=dg.DefaultScheduleStatus.STOPPED,
        ))
    return defs
