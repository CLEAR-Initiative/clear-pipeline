import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import dagster as dg
import pandas as pd
from pydantic import Field

from clear_pipeline.defs.gx_pipeline import iceberg_events, iceberg_signals
from clear_pipeline.defs.gx_pipeline.gx_utils import validate_dataframe
from clear_pipeline.defs.gx_pipeline.signal_ids import InvalidExternalId, mint
from clear_pipeline.defs.gx_pipeline.silver_batch import SilverBatch
from clear_pipeline.defs.gx_pipeline.sources import GXSource, Quarantined, Supersedes, UpdatesContent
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
from clear_pipeline.providers.intake_record import IntakeRecord, with_signal_media
from clear_pipeline.providers.llm import make_llm_provider
from clear_pipeline.providers.router import RouterMetrics, route
from clear_pipeline.providers.signal import GroupMember
from clear_pipeline.providers.signal_classifier import classify_signal
from clear_pipeline.providers.event import ACTIVE_EVENTS_WINDOW_DAYS
from clear_pipeline.signals.config import settings

_BRONZE_COLUMNS = ["externalId", "publishedAt", "s3Key"]
_SILVER_COLUMNS = ["externalId", "signalId", "publishedAt", "title", "description", "severity", "envelope"]

def gold_pool(source: str) -> str:
    return f"gx_{source}_gold"

GX_RETRY_POLICY = dg.RetryPolicy(max_retries=2, delay=30, backoff=dg.Backoff.EXPONENTIAL)

class BronzeConfig(dg.Config):
    replay: bool = Field(
        default=False,
        description=(
            "Read the records under quarantine/<source>/ instead of polling the source, "
            "and leave the source's cursor where it is."
        ),
    )


class _IdConflict(Exception):
    ...


def _s3():
    return lake.s3_client(), settings.s3_bucket


def _district_key(geoparsed: dict | None) -> str | None:
    if not geoparsed or not geoparsed.get("display_name"):
        return None
    parts = [p.strip() for p in geoparsed["display_name"].split(",") if p.strip()]
    return parts[1] if len(parts) > 1 else (parts[0] if parts else None)


def _signal_keep(df: pd.DataFrame) -> pd.Series:
    occ = df["occurrence"].fillna(False)
    if "analysis" not in df.columns:
        return occ
    return occ & ~df["analysis"].fillna(False)


def _has_location(signal_input: dict) -> bool:
    return bool(
        signal_input.get("locationId")
        or (signal_input.get("lat") is not None and signal_input.get("lng") is not None)
        or signal_input.get("geoparsedData")
        or signal_input.get("countryIds")
    )


def _already_synced(polled_hash: str | None, gold_hash: str | None, pushed_state: str | None) -> bool:
    return (
        polled_hash is not None
        and gold_hash == polled_hash
        and (pushed_state or "").startswith(f"{polled_hash}|")
    )


ROUTER_SOURCES: frozenset[str] = frozenset({"sudan_witness", "reliefweb", "inso"})


def build_gx_source_assets(source: GXSource) -> list:
    src = source.source
    group = f"{src}_gx"
    router_on = src in ROUTER_SOURCES

    content_hash = getattr(source, "content_hash", None)
    raw_ext, raw_content_type = getattr(source, "raw_format", ("json", "application/json"))
    sidecar = getattr(source, "sidecar", None)
    quarantine_reason = getattr(source, "quarantine_reason", None)
    rejection_reason = getattr(source, "rejection_reason", None)
    can_quarantine = quarantine_reason is not None or rejection_reason is not None
    files = getattr(source, "files", None)
    replay_record = getattr(source, "replay_record", None)
    to_silver_inputs = getattr(source, "to_silver_inputs", None)
    extract = getattr(source, "extract", None)
    resume = getattr(source, "resume", None)
    to_silver_batch = getattr(source, "to_silver_batch", None)
    if extract is not None and to_silver_inputs is None and to_silver_batch is None:
        raise TypeError(f"{src}: `extract` needs `to_silver_inputs` or `to_silver_batch` to receive its answer")

    def _quarantine(s3, bucket: str, key: str, body: bytes, meta: dict, reason: str, stage: str) -> tuple[str, str | None]:
        q_key = key.replace("raw/", "quarantine/", 1)
        previous = (lake.read_json(s3, bucket, lake.sidecar_key(q_key)) or {}).get("reason")
        lake.write_raw(s3, bucket, q_key, body, raw_content_type)
        lake.write_json(s3, bucket, lake.sidecar_key(q_key), {**meta, "reason": reason, "stage": stage})
        return q_key, previous

    def _previously(reason: str | None) -> str:
        return f" (previously: {reason})" if reason else ""

    def _quarantine_record(
        context, s3, bucket: str, bronze_row: dict, raw: bytes, e: Quarantined, stage: str, **extra_meta,
    ) -> int:
        if not can_quarantine:
            raise e
        meta = lake.read_json(s3, bucket, lake.sidecar_key(bronze_row["s3Key"])) or {}
        q_key, previous = _quarantine(s3, bucket, bronze_row["s3Key"], raw, {**meta, **extra_meta}, str(e), stage)
        context.log.warning("[%s %s] quarantined %s: %s%s", src, stage, q_key, e, _previously(previous))
        if files is None:
            return 0
        try:
            failures = lake.copy_files(s3, bucket, bronze_row["s3Key"], q_key)
        except Exception as exc:
            failures = {lake.files_prefix(bronze_row["s3Key"]): exc}
        for key, exc in failures.items():
            context.log.error(
                "[%s %s] failed to copy a file of email %s to quarantine (%s)",
                src, stage, bronze_row["externalId"], key, exc_info=exc,
            )
        return len(failures)

    def _file_counts(**counts: int) -> dict[str, int]:
        return counts if files is not None else {}

    def _store_files(context, s3, bucket: str, key: str, ext_id: str, record) -> tuple[int, int]:
        if files is None:
            return 0, 0
        stored = failed = 0
        try:
            found = files(record)
        except Exception:
            context.log.exception("[%s bronze] cannot read the files of email %s", src, ext_id)
            return 0, 1
        for file in found:
            try:
                lake.write_file(
                    s3, bucket, key, file.content, sha256=file.sha256, filename=file.filename, content_type=file.content_type,
                    meta={"emailSha256": ext_id, **file.inline_meta},
                )
                stored += 1
            except Exception:
                context.log.exception("[%s bronze] failed to store a file of email %s", src, ext_id)
                failed += 1
        return stored, failed

    def _record_prefix(key: str) -> str:
        return key.rsplit("/", 1)[0] + "/" if content_hash is not None else key.rsplit(".", 1)[0] + "."

    def _replay(context, s3, bucket: str) -> dict[str, Any]:
        if replay_record is None:
            raise TypeError(f"{src}: a replay needs a `replay_record` hook")
        newest: dict[str, str] = {}
        objects = lake.list_objects(s3, bucket, f"quarantine/{src}/")
        for obj in sorted(objects, key=lambda o: (o["LastModified"], o["Key"])):
            if not obj["Key"].endswith(".meta.json") and not lake.is_file_key(obj["Key"]):
                newest[_record_prefix(obj["Key"])] = obj["Key"]
        records = {}
        for key in newest.values():
            try:
                records[key] = replay_record(
                    lake.read_raw(s3, bucket, key), lake.read_json(s3, bucket, lake.sidecar_key(key)) or {}
                )
            except Exception:
                context.log.exception("[%s bronze] cannot replay %s", src, key)
        return records

    @dg.asset(
        name=f"{src}_bronze",
        group_name=group,
        description=f"Poll {src}, write each raw record to S3 bronze (unchanged from production's raw_{src}).",
        retry_policy=GX_RETRY_POLICY,
    )
    def _bronze(context: dg.AssetExecutionContext, config: BronzeConfig) -> pd.DataFrame:
        poll_started = datetime.now(UTC)
        if config.replay:
            replayed = _replay(context, *_s3())
            records, quarantine_keys = list(replayed.values()), list(replayed)
        else:
            records = source.poll(source.last_synced())
            quarantine_keys = [None] * len(records)
        context.log.info("[%s bronze] %d records fetched", src, len(records))

        if not records:
            context.add_output_metadata({"records_fetched": 0, "quarantined": 0, "rejected": 0})
            return pd.DataFrame(columns=_BRONZE_COLUMNS)

        s3, bucket = _s3()
        rows: list[dict] = []
        written = failed = quarantined = rejected = files_stored = files_failed = 0
        for record, quarantine_key in zip(records, quarantine_keys, strict=True):
            ext_id = key = None
            try:
                ext_id = source.external_id(record)
                rejection = rejection_reason(record) if rejection_reason is not None else None
                if rejection:
                    context.log.warning("[%s bronze] rejected email %s, not stored: %s", src, ext_id, rejection)
                    rejected += 1
                    if quarantine_key is not None:
                        lake.delete_record(s3, bucket, quarantine_key)
                        context.log.info("[%s bronze] deleted %s from quarantine", src, quarantine_key)
                    continue
                pub_at = source.published_at(record)
                revision = content_hash(record) if content_hash is not None else None
                key = lake.raw_key(src, pub_at, ext_id, revision=revision, ext=raw_ext)
                meta = sidecar(record) if sidecar is not None else None
                reason = quarantine_reason(record) if quarantine_reason is not None else None
                if reason:
                    q_key, previous = _quarantine(s3, bucket, key, source.raw_bytes(record), meta or {}, reason, "bronze")
                    context.log.warning("[%s bronze] quarantined %s: %s%s", src, q_key, reason, _previously(previous))
                    quarantined += 1
                    continue
                if not (config.replay and lake.exists(s3, bucket, key)):
                    lake.write_raw(s3, bucket, key, source.raw_bytes(record), raw_content_type)
                    if meta is not None:
                        lake.write_json(s3, bucket, lake.sidecar_key(key), meta)
                stored, lost = _store_files(context, s3, bucket, key, ext_id, record)
                files_stored += stored
                files_failed += lost
                rows.append({"externalId": ext_id, "publishedAt": pub_at, "s3Key": key})
                written += 1
            except Exception as exc:
                http_status = None
                response = getattr(exc, "response", None)
                if isinstance(response, dict):
                    http_status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                context.log.exception(
                    "[%s bronze] failed to write a record (external_id=%s key=%s http_status=%s)",
                    src, ext_id, key, http_status,
                )
                failed += 1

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

        if failed:
            context.log.warning("[%s bronze] %d record(s) failed — watermark held for retry", src, failed)
        elif not config.replay:
            source.set_watermark(poll_started)

        context.add_output_metadata({
            "records_fetched": len(records), "written": written, "failed": failed,
            "skipped_unchanged": skipped, "quarantined": quarantined, "rejected": rejected,
            **_file_counts(files_stored=files_stored, files_failed=files_failed),
        })
        return pd.DataFrame(rows, columns=_BRONZE_COLUMNS)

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
            extracted = reused = quarantined = files_failed = 0
            for bronze_row in bronze_df.to_dict("records"):
                key = lake.raw_key(
                    src, bronze_row["publishedAt"], bronze_row["externalId"],
                    layer="extracted", revision=source.extraction_version,
                )
                stored = lake.read_json(s3, bucket, key)
                if stored is not None:
                    resumed = resume(stored) if resume is not None else None
                    if resumed is not None:
                        lake.write_json(s3, bucket, key, resumed)
                    reused += 1
                else:
                    raw = s3.get_object(Bucket=bucket, Key=bronze_row["s3Key"])["Body"].read()
                    try:
                        answer = extract(source.parse(raw))
                    except Quarantined as e:
                        files_failed += _quarantine_record(context, s3, bucket, bronze_row, raw, e, "extract")
                        quarantined += 1
                        continue
                    lake.write_json(s3, bucket, key, answer)
                    extracted += 1
                rows.append({**bronze_row, "extractionKey": key})
            context.add_output_metadata({
                "extracted": extracted, "reused": reused, "quarantined": quarantined,
                **_file_counts(files_failed=files_failed),
            })
            return pd.DataFrame(rows, columns=columns)

        extract_assets.append(_extract)

    def _silver_batch(s3, bucket: str, bronze_row: dict, raw: bytes, source_id: str, seen: dict[str, dict]) -> SilverBatch:
        record = source.parse(raw)
        args = (lake.read_json(s3, bucket, bronze_row["extractionKey"]),) if extract is not None else ()
        if to_silver_batch is not None:
            batch = to_silver_batch(record, source_id, *args, seen)
        elif to_silver_inputs is not None:
            batch = SilverBatch(to_silver_inputs(record, source_id, *args))
        else:
            return SilverBatch([source.to_silver_input(record, source_id)])
        duplicates = sorted({signal["externalId"] for signal in batch.inputs} & seen.keys())
        if duplicates:
            raise Quarantined(f"externalId(s) {duplicates} already produced in this batch")
        return batch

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

        silver_inputs: list[tuple[dict, dict, str]] = []
        seen: dict[str, dict] = {}
        quarantined = files_failed = rows_refused = 0
        held = set(lake.list_keys(s3, bucket, f"quarantine/{src}/"))
        for bronze_row in bronze_df.to_dict("records"):
            raw = s3.get_object(Bucket=bucket, Key=bronze_row["s3Key"])["Body"].read()
            try:
                silver_batch = _silver_batch(s3, bucket, bronze_row, raw, source_id, seen)
            except Quarantined as e:
                files_failed += _quarantine_record(context, s3, bucket, bronze_row, raw, e, "silver")
                quarantined += 1
                continue
            fans_out = to_silver_batch is not None or to_silver_inputs is not None
            batch = [(si, si["externalId"] if fans_out else bronze_row["externalId"]) for si in silver_batch.inputs]
            seen.update({ext_id: si for si, ext_id in batch})
            refused = silver_batch.refused
            if refused:
                error = Quarantined(f"{len(refused)} row(s) refused, see refusedRows: {', '.join(refused)}")
                files_failed += _quarantine_record(
                    context, s3, bucket, bronze_row, raw, error, "silver", refusedRows=refused,
                )
                quarantined += 1
                rows_refused += len(refused)
            q_sidecar = lake.sidecar_key(bronze_row["s3Key"].replace("raw/", "quarantine/", 1))
            if q_sidecar in held:
                q_meta = lake.read_json(s3, bucket, q_sidecar) or {}
                envelopes = {ext_id: si.get("_envelope") or {} for si, ext_id in batch}
                signals = [
                    ext_id for ext_id, envelope in envelopes.items()
                    if not settings.router_gate_active or envelope.get("occurrence") is not False
                ]
                text_pending = (settings.router_context_active or settings.router_gate_active) and any(
                    envelope.get("analysis") for envelope in envelopes.values()
                )
                lake.write_json(s3, bucket, q_sidecar, {**q_meta, "incidents": signals, "textPending": text_pending, "refusedRows": refused})
            silver_inputs.extend((bronze_row, signal_input, ext_id) for signal_input, ext_id in batch)

        rows: list[dict] = []
        id_failed = 0
        for bronze_row, signal_input, ext_id in silver_inputs:
            try:
                sid = mint(signal_input.get("externalId"), source.id_prefix)
            except InvalidExternalId:
                context.log.exception("[%s silver] %s gets no Signal id — dropped", src, ext_id)
                id_failed += 1
                continue
            signal_input["rawS3Key"] = bronze_row["s3Key"]
            intake = IntakeRecord.from_signal_input(
                signal_input, external_id=ext_id, source=src,
            )
            signal_input = with_signal_media(intake.to_signal_input(), intake)

            key = lake.raw_key(src, bronze_row["publishedAt"], ext_id, layer="silver")
            lake.write_json(s3, bucket, key, {**signal_input, "id": sid})

            rows.append({
                "externalId": ext_id,
                "signalId": sid,
                "publishedAt": intake.published_at,
                "title": intake.title,
                "description": intake.lead,
                "severity": intake.severity,
                "lat": intake.lat,
                "lng": intake.lng,
                "geoparsedData": intake.geoparsed_data,
                "signalInput": signal_input,
                "envelope": intake.envelope_payload() if intake.pre_routed else None,
            })

        context.add_output_metadata({
            "rows": len(rows), "quarantined": quarantined, "rows_refused": rows_refused, "id_failed": id_failed,
            **_file_counts(files_failed=files_failed),
        })
        if not rows:
            return pd.DataFrame(columns=_SILVER_COLUMNS)
        df = pd.DataFrame(rows)
        df["severity"] = pd.Series([r["severity"] for r in rows], dtype=object)
        return df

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
                    row["signalInput"], external_id=ext_id, source=src,
                )
                rec.event_type = row.get("eventType")
                rec.apply_envelope(row.get("envelope"))
                d = route(rec, llm=llm, metrics=metrics)
                occ.append(d.occurrence)
                ana.append(d.analysis)
                by.append(d.decided_by)
            except Exception as exc:  # noqa: BLE001 — shadow router must never break ingest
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

    def _hold_unstored_texts(context, rows: list[dict]) -> tuple[int, int]:
        s3, bucket = _s3()
        files_failed = 0
        for row in rows:
            key = row["signalInput"]["rawS3Key"]
            error = Quarantined(f"the text of {row['externalId']} is not in the knowledge base")
            files_failed += _quarantine_record(
                context, s3, bucket, {"s3Key": key, "externalId": row["externalId"]},
                lake.read_raw(s3, bucket, key), error, "context", textPending=True,
            )
        return len(rows), files_failed

    def _clear_text_pending(rows: list[dict]) -> None:
        s3, bucket = _s3()
        held = set(lake.list_keys(s3, bucket, f"quarantine/{src}/"))
        for row in rows:
            q_sidecar = lake.sidecar_key(row["signalInput"]["rawS3Key"].replace("raw/", "quarantine/", 1))
            if q_sidecar in held:
                q_meta = lake.read_json(s3, bucket, q_sidecar) or {}
                lake.write_json(s3, bucket, q_sidecar, {**q_meta, "textPending": False})

    @dg.asset(
        name=f"{src}_context",
        group_name=group,
        ins={"route_df": dg.AssetIn(key=f"{src}_route")},
        description=(
            "Context branch (C-1445 slice 4): analysis-/both-labelled intake records "
            "are mapped straight into the knowledgebase — text = title + lead, "
            "locations and event span reused from the record (no re-parse, no "
            "re-extract) — and embedded. Runs off `_route`, parallel to the event "
            "branch: a `both` row stays in `_reconcile` too, so it lands in context "
            "AND events off the one record. For a source that can quarantine, push "
            "waits for this asset, and a record whose text was not stored is "
            "quarantined. SHADOW by default "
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

        from clear_pipeline.defs.knowledgebase.router_context import ingest_intake_records
        from clear_pipeline.providers.embedding import make_embedding_provider

        rows = analysis_df.to_dict("records")
        records = []
        for row in rows:
            rec = IntakeRecord.from_signal_input(
                row["signalInput"], external_id=row.get("externalId"), source=src,
            )
            rec.event_type = row.get("eventType")
            rec.apply_envelope(row.get("envelope"))
            records.append(rec)
        try:
            summary = ingest_intake_records(records, embedder=make_embedding_provider(), log=context.log)
        except Exception:
            if not can_quarantine:
                raise
            context.log.exception("[%s context] no text of this run could be stored", src)
            quarantined, files_failed = _hold_unstored_texts(context, rows)
            return dg.MaterializeResult(metadata={
                "analysis_rows": n, "both_rows": both, "ingested": 0, "failed": n, "mode": "active",
                "quarantined": quarantined, **_file_counts(files_failed=files_failed),
            })
        held_counts: dict[str, int] = {}
        if can_quarantine:
            stored_ids = set(summary["stored_ids"])
            _clear_text_pending([r for r in rows if r["externalId"] in stored_ids])
            quarantined, files_failed = _hold_unstored_texts(context, [r for r in rows if r["externalId"] not in stored_ids])
            held_counts = {"quarantined": quarantined, **_file_counts(files_failed=files_failed)}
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
                **held_counts,
            },
        )

    @dg.asset(
        name=f"{src}_reconcile",
        pool=gold_pool(src),
        retry_policy=GX_RETRY_POLICY,
        group_name=group,
        ins={"silver_df": dg.AssetIn(key=f"{src}_route" if router_on else f"{src}_classify")},
        description=(
            "Resolve supersession groups against the whole gold table (not just this "
            "batch), including the group a batch row left; drop superseded rows and "
            "flag retractions; then apply the router gate. Pass-through if the "
            "source defines no group hooks."
        ),
    )
    def _reconcile(context: dg.AssetExecutionContext, silver_df: pd.DataFrame) -> pd.DataFrame:
        df = silver_df.copy()
        gate_on = settings.router_gate_active and "occurrence" in df.columns and not df.empty
        gated = set(df.loc[~_signal_keep(df), "externalId"]) if gate_on else set()
        kept, metadata = _supersede(df, gated)
        gated_new = (metadata or {}).pop("gated_new_rows", 0)
        would_drop = int((~_signal_keep(kept)).sum()) if "occurrence" in kept.columns and not kept.empty else 0
        if settings.router_gate_active:
            dropped = gated_new + would_drop
            if would_drop:
                kept = kept[_signal_keep(kept)].reset_index(drop=True)
            if dropped:
                context.log.info(
                    "[%s reconcile] router gate ACTIVE — dropped %d non-signal row(s) (non-occurrence or analysis-high)",
                    src, dropped,
                )
        else:
            dropped = 0
            if would_drop:
                context.log.info(
                    "[%s reconcile] router gate SHADOW — would drop %d non-signal row(s) (non-occurrence or analysis-high) (kept)",
                    src, would_drop,
                )
        if metadata is not None:
            metadata["router_gate_dropped"] = dropped
            metadata["rows_out"] = len(kept)
            context.add_output_metadata(metadata)
        return kept

    def _supersede(df: pd.DataFrame, gated: set[str]) -> tuple[pd.DataFrame, dict | None]:
        if df.empty or not isinstance(source, Supersedes):
            df["groupKey"] = [None] * len(df)
            df["retracted"] = [False] * len(df)
            return df, None

        signals_table = iceberg_signals.get_signals_table(src)
        stored_keys = iceberg_signals.stored_group_keys(signals_table, list(df["externalId"]))
        new_gated = gated - stored_keys.keys()
        if new_gated:
            df = df[~df["externalId"].isin(new_gated)].reset_index(drop=True)

        batch_members: dict[str, GroupMember] = {}
        batch_signal_inputs: dict[str, Any] = {row.externalId: row.signalInput for row in df.itertuples()}
        for row in df.itertuples():
            member = source.group_member(row.externalId, (row.signalInput or {}).get("rawData"))
            if member is not None:
                batch_members[row.externalId] = member

        touched = sorted(
            {m["groupKey"] for m in batch_members.values()}
            | {key for key in stored_keys.values() if key is not None}
        )
        if not touched:
            df["groupKey"] = [None] * len(df)
            df["retracted"] = [False] * len(df)
            return df, {"rows_in": len(df) + len(new_gated), "rows_out": len(df), "groups": 0,
                        "gated_new_rows": len(new_gated)}
        gold_by_id = {r["externalId"]: r for r in iceberg_signals.signals_in_groups(signals_table, touched)}
        in_gold_batch = [e for e in batch_signal_inputs if e in stored_keys and e not in gold_by_id]
        for r in iceberg_signals.signals_by_external_ids(signals_table, in_gold_batch):
            gold_by_id[r["externalId"]] = r
        gold_rows = list(gold_by_id.values())

        members_by_group: dict[str, list[GroupMember]] = {}
        for member in batch_members.values():
            members_by_group.setdefault(member["groupKey"], []).append(member)
        for gold_row in gold_rows:
            if gold_row["externalId"] in batch_signal_inputs:
                continue
            member = source.group_member(gold_row["externalId"], (gold_row["signalInput"] or {}).get("rawData"))
            if member is not None:
                members_by_group.setdefault(member["groupKey"], []).append(member)

        to_retract: set[str] = set()
        for members in members_by_group.values():
            to_retract |= source.resolve_group(members)

        changed: list[dict] = []
        for gold_row in gold_rows:
            ext_id = gold_row["externalId"]
            should_retract = ext_id in to_retract
            fresh_signal_input = batch_signal_inputs.get(ext_id)
            retracted_changed = bool(gold_row.get("retracted")) != should_retract
            if not retracted_changed and fresh_signal_input is None:
                continue
            if fresh_signal_input is not None:
                gold_row["signalInput"] = fresh_signal_input
                member = batch_members.get(ext_id)
                gold_row["groupKey"] = member["groupKey"] if member is not None else None
            gold_row["retracted"] = should_retract
            changed.append(gold_row)
        if changed:
            iceberg_signals.upsert_signals(signals_table, changed)

        keep_mask = [ext_id not in to_retract for ext_id in df["externalId"]]
        df["groupKey"] = [
            (batch_members[ext_id]["groupKey"] if ext_id in batch_members else None)
            for ext_id in df["externalId"]
        ]
        df["retracted"] = [False] * len(df)
        kept = df[keep_mask].reset_index(drop=True)

        return kept, {
            "rows_in": len(df) + len(new_gated),
            "rows_out": len(kept),
            "groups": len(members_by_group),
            "batch_rows_superseded": int(len(df) - len(kept)),
            "gold_rows_retracted": sum(1 for r in changed if r["retracted"]),
            "gold_rows_unretracted": sum(1 for r in changed if not r["retracted"]),
            "gated_new_rows": len(new_gated),
        }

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
        df["eventType"] = pd.Series(types, index=df.index, dtype=object)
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
        description=(
            "Heuristic district key from the geoparser's display_name. For a "
            "`places_from_text` source (C-2174) or a `places_from_source_point` "
            "source (ACLED, C-2191), also runs the sudan-war-x LLM placer "
            "(best-effort per signal) to fold a resolved locationId onto the "
            "signalInput and set districtKey from the placement — otherwise the "
            "signal pins to its country L0. A source-point source whose provider "
            "coordinates clear its accuracy gate places from the point (coords "
            "win, text only supplements within-state); below the gate it falls "
            "back to text bounded to the point's state, dropping the coarse coords "
            "only when the text resolves in that state, otherwise keeping the "
            "coarse point. Only countries in the placement flow run this; the rest "
            "keep the provider point. With plan=False a named place is promoted to "
            "an L4 point (a clear-api write)."
        ),
    )
    def _geo(context: dg.AssetExecutionContext, classify_df: pd.DataFrame) -> pd.DataFrame:
        df = classify_df.copy()
        if df.empty:
            df["districtKey"] = pd.Series(dtype=object)
            return df
        df["districtKey"] = df["geoparsedData"].map(_district_key)
        placement_meta: dict[str, int] = {}
        if getattr(source, "places_from_text", False) or getattr(source, "places_from_source_point", False):
            placement_meta = _place_from_text(context, df)
        unresolved = int(df["districtKey"].isna().sum())
        context.add_output_metadata(
            {"rows": len(df), "unresolved_district": unresolved, **placement_meta}
        )
        return df

    def _place_from_text(context: dg.AssetExecutionContext, df: pd.DataFrame) -> dict[str, int]:
        from clear_pipeline.defs.gx_pipeline import text_placement

        default_country = getattr(source, "placement_country", None)
        default_code = getattr(source, "placement_country_code", None)
        locale_fn = getattr(source, "placement_locale", None)
        if default_country is None and locale_fn is None:
            return {"text_placed": 0, "text_failed": 0, "text_kept_at_country": 0,
                    "source_placed": 0, "source_kept": 0}
        point_fn = getattr(source, "placement_source_point", None)
        place_text = getattr(source, "placement_text", None)
        placed = failed = kept_at_country = source_placed = source_kept = 0
        resolved: list[tuple[Any, Any]] = []
        for i in df.index:
            signal_input = dict(df.at[i, "signalInput"] or {})
            country, code = locale_fn(signal_input) if locale_fn is not None else (default_country, default_code)
            if country is None:
                kept_at_country += 1
                continue
            text = (place_text(signal_input) if place_text is not None else None) or df.at[i, "description"]
            point = point_fn(signal_input) if point_fn is not None else None
            from_source = coarse_point = False
            if point is not None:
                placement = text_placement.plan_from_source_point(
                    df.at[i, "title"], text, country, point, country_code=code, log=context.log,
                )
                from_source = True
            elif point_fn is not None and signal_input.get("lat") is not None and signal_input.get("lng") is not None:
                coarse_point = True
                lat, lng = signal_input["lat"], signal_input["lng"]
                if not code:
                    code = text_placement.country_code_at(lat, lng, log=context.log)
                placement = text_placement.plan_from_coarse_point(
                    df.at[i, "title"], text, country, (lat, lng), country_code=code, log=context.log,
                )
            else:
                placement = text_placement.plan_from_text(
                    df.at[i, "title"], text, country, code, log=context.log,
                )
            if placement is None:
                failed += 1
                continue
            loc_id = text_placement.resolved_location_id(placement)
            if loc_id:
                if coarse_point:
                    signal_input.pop("lat", None)
                    signal_input.pop("lng", None)
                signal_input["locationId"] = loc_id
                df.at[i, "signalInput"] = signal_input
                placed += 1
            if from_source:
                source_placed += 1
            elif coarse_point and not loc_id:
                source_kept += 1
            elif not loc_id:
                kept_at_country += 1
            if loc_id or from_source or coarse_point:
                resolved.append((i, placement))
        if resolved:
            text_placement.refresh_locations(log=context.log)
        for i, placement in resolved:
            if (dk := text_placement.district_key(placement, log=context.log)) is not None:
                df.at[i, "districtKey"] = dk
        context.log.info(
            "[%s geo] placement resolved %d/%d signal(s) beyond country level "
            "(%d from source point, %d coarse point kept, %d failed, %d kept at country)",
            src, placed, len(df), source_placed, source_kept, failed, kept_at_country,
        )
        return {
            "text_placed": placed, "text_failed": failed,
            "text_kept_at_country": kept_at_country,
            "source_placed": source_placed, "source_kept": source_kept,
        }

    def _load_open_gold_event_ids(now: datetime) -> dict[tuple[str, str], str]:
        cutoff = now - timedelta(days=ACTIVE_EVENTS_WINDOW_DAYS)
        events_table = iceberg_events.get_events_table(src)
        current_df = iceberg_events.current_events_df(events_table)
        open_event_ids: dict[tuple[str, str], str] = {}
        for row in current_df.to_dict("records"):
            try:
                last_touched = datetime.fromisoformat(str(row["lastSignalCreatedAt"]).replace("Z", "+00:00"))
                if last_touched.tzinfo is None:
                    last_touched = last_touched.replace(tzinfo=UTC)
            except (KeyError, ValueError, AttributeError, TypeError):
                continue
            if last_touched < cutoff:
                continue
            # Grouping key: the district and the primary glide code (one code per
            # level-3 type), as providers/event.py groups. `eventType` (level 2)
            # stays on the row for the router; it no longer decides a match.
            district, glide_code = row.get("districtKey"), row.get("glideCode")
            if district and glide_code:
                open_event_ids[(district, glide_code)] = row["eventId"]
        return open_event_ids

    @dg.asset(
        name=f"{src}_temporal",
        group_name=group,
        retry_policy=GX_RETRY_POLICY,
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
        batch_new: dict[tuple[str, str], str] = {}

        event_ids, outcomes = [], []
        for row in df.itertuples():
            key = (row.districtKey, row.glideCode)
            if row.districtKey is None or row.glideCode is None:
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
        retry_policy=GX_RETRY_POLICY,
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
                    "severity": row.severity,
                    "casualties": None,
                    "signalIds": [],
                    "startedAt": row.publishedAt,
                    "firstSignalCreatedAt": row.publishedAt,
                }
                bundles[row.eventId] = bundle
            else:
                bundle["title"] = row.title or bundle["title"]
                bundle["description"] = row.description or bundle["description"]

            bundle["signalIds"] = list({*bundle["signalIds"], row.signalId})
            _sevs = [s for s in (bundle["severity"], row.severity) if s is not None]
            bundle["severity"] = max(_sevs) if _sevs else None
            published = row.publishedAt
            last = bundle.get("lastSignalCreatedAt")
            if not last or pd.Timestamp(published) > pd.Timestamp(str(last)):
                bundle["lastSignalCreatedAt"] = published
            bundle.setdefault("newSignalRows", []).append({
                "externalId": row.externalId,
                "signalId": row.signalId,
                "eventId": row.eventId,
                "relevanceScore": row.relevanceScore,
                "eventType": row.eventType,
                "glideCode": getattr(row, "glideCode", None),
                "districtKey": row.districtKey,
                "matchOutcome": row.matchOutcome,
                "createdAt": now_iso,
                "pushedAt": None,
                "groupKey": row.groupKey,
                "retracted": row.retracted,
                "signalInput": row.signalInput,
                "routeOccurrence": getattr(row, "occurrence", None),
                "routeAnalysis": getattr(row, "analysis", None),
            })
            casualties = (row.signalInput or {}).get("casualties")
            if casualties is not None:
                bundle["casualties"] = (bundle.get("casualties") or 0) + casualties

        context.add_output_metadata({"events": len(bundles), "signals": len(df)})
        return list(bundles.values())

    def _key_drift(signals_table, signal_rows: list[dict]) -> tuple[dict, int]:
        stored = iceberg_signals.grouping_keys(signals_table, [r["externalId"] for r in signal_rows])
        drift: dict[str, dict] = {}
        unresolved = 0
        for row in signal_rows:
            if row["externalId"] not in stored:
                continue
            # The grouping key: district and glide code. A row stored before
            # glideCode was kept has none, so it is unresolved, not drifted.
            old = dict(zip(("districtKey", "glideCode"), stored[row["externalId"]], strict=True))
            if None in old.values() or row["districtKey"] is None or row.get("glideCode") is None:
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

        push_state = iceberg_signals.existing_push_state(
            signals_table, [r["externalId"] for r in signal_rows]
        )
        for sig_row in signal_rows:
            existing = push_state.get(sig_row["externalId"])
            if existing is not None:
                sig_row["pushedAt"] = existing["pushedAt"]
                sig_row["pushedState"] = existing["pushedState"]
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
                "type_drift": sum("glideCode" in c for c in drift.values()),
                "drift_unresolved": unresolved,
            })
        yield dg.Output(pd.DataFrame(signal_rows), metadata=metadata)
        if content_hash:
            yield dg.AssetCheckResult(
                check_name="grouping_key_drift",
                passed=not drift,
                severity=dg.AssetCheckSeverity.WARN,
                metadata={"drifted": len(drift), "rows": dict(list(drift.items())[:50])},
            )

    content_update = source.content_update if isinstance(source, UpdatesContent) else None
    commit_watermark = getattr(source, "commit_watermark", None)

    def _send_update(row: dict, *, retracted: bool) -> dict:
        if content_update is None:
            raise TypeError(f"{src} sends no content updates")
        return update_signal_content(content_update.build(row["signalInput"], retracted=retracted))

    def _alias(row: dict, postgres_id: str) -> dict | None:
        if postgres_id == row["signalId"]:
            return None
        return {"signalId": row["signalId"], "externalId": row["signalInput"]["externalId"], "legacyId": postgres_id}

    def _quarantine_prefixes(rows) -> set[str]:
        return {
            _record_prefix(key.replace("raw/", "quarantine/", 1))
            for row in rows if (key := (row["signalInput"] or {}).get("rawS3Key"))
        }

    def _hold_reason(signals_table, q_meta: dict, waiting_ids: set[str]) -> str | None:
        if q_meta.get("textPending"):
            return "its text is not stored yet"
        if q_meta.get("refusedRows"):
            return "it has refused rows"
        incidents = q_meta.get("incidents") or []
        in_gold = {row["externalId"] for row in iceberg_signals.signals_by_external_ids(signals_table, incidents)}
        missing = [ext_id for ext_id in incidents if ext_id not in in_gold or ext_id in waiting_ids]
        return f"{missing} have no Signal yet" if missing else None

    def _release_quarantine(context, signals_table, todo: dict[str, list[dict]], pushed: list[dict]) -> None:
        s3, bucket = _s3()
        held = lake.list_keys(s3, bucket, f"quarantine/{src}/")
        if not held:
            return
        pushed_ids = {row["externalId"] for row in pushed}
        waiting = [row for rows in todo.values() for row in rows if row["externalId"] not in pushed_ids]
        waiting_ids = {row["externalId"] for row in waiting}
        held_records = [key for key in held if not key.endswith(".meta.json") and not lake.is_file_key(key)]
        sidecars = {q_key: lake.read_json(s3, bucket, lake.sidecar_key(q_key)) or {} for q_key in held_records}
        copies = {_record_prefix(q_key): q_key for q_key, q_meta in sidecars.items() if q_meta.get("incidents") is not None}
        copies |= {
            _record_prefix(q_key): q_key
            for row in pushed if (key := (row["signalInput"] or {}).get("rawS3Key"))
            for q_key in (key.replace("raw/", "quarantine/", 1),)
        }
        landed = (copies.keys() & {_record_prefix(q_key) for q_key in held_records}) - _quarantine_prefixes(waiting)
        for prefix, q_key in copies.items():
            reason = _hold_reason(signals_table, sidecars.get(q_key, {}), waiting_ids) if prefix in landed else None
            if reason:
                landed.discard(prefix)
                context.log.info("[%s push] keeps %s in quarantine: %s", src, q_key, reason)
        released = (*landed, *(lake.files_prefix(copies[prefix]) for prefix in landed))
        for key in held:
            if key.startswith(released):
                lake.delete(s3, bucket, key)
                context.log.info("[%s push] released %s from quarantine", src, key)

    @dg.asset(
        name=f"{src}_push",
        pool=gold_pool(src),
        group_name=group,
        deps=[f"{src}_gold", *([f"{src}_context"] if router_on and can_quarantine else [])],
        description=(
            "Create new gold signals in clear-api; send revisions and retractions for "
            "sources with an update hook. Event push is stubbed (iceberg_events.py)."
        ),
    )
    def _push(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        signals_table = iceberg_signals.get_signals_table(src)
        run_config: Mapping[str, Any] = context.run.run_config
        bronze_config = BronzeConfig(**run_config.get("ops", {}).get(f"{src}_bronze", {}).get("config", {}))
        if commit_watermark is not None and not bronze_config.replay:
            commit_watermark()
        todo = iceberg_signals.signals_to_sync(signals_table, can_update=content_update is not None)

        if settings.router_gate_active and todo.get("create"):
            kept = [
                r for r in todo["create"]
                if r.get("routeOccurrence") is not False and r.get("routeAnalysis") is not True
            ]
            dropped = len(todo["create"]) - len(kept)
            if dropped:
                context.log.info(
                    "[%s push] router gate ACTIVE — skipped %d non-signal gold row(s) (non-occurrence or analysis-high)",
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
                            if "CONFLICT" in exc.codes():
                                raise _IdConflict(exc.messages()) from exc
                            raise
                        sent_hash = (row["signalInput"] or {}).get("contentHash")
                        if content_update is not None and (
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
                            context.log.warning(
                                "[%s push] signal %s not found in clear-api — not re-created",
                                src, row["externalId"],
                            )
                            counts["not_found"] += 1
                    else:
                        try:
                            response = _send_update(row, retracted=True)
                        except ClearApiNotFound:
                            pass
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

        counts["aliased"] = iceberg_signals.upsert_aliases(aliases)
        iceberg_signals.upsert_signals(signals_table, to_upsert)
        _release_quarantine(context, signals_table, todo, to_upsert)

        context.log.info("[%s push] %s", src, " ".join(f"{k}={v}" for k, v in counts.items()))
        return dg.MaterializeResult(metadata=counts)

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
        import great_expectations as gx
        if df.empty:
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
        import great_expectations as gx
        if df.empty:
            return dg.AssetCheckResult(passed=True, metadata={"row_count": 0, "skipped": "nothing changed"})
        located = df["signalInput"].map(_has_location)
        result = validate_dataframe(
            df.assign(hasLocation=located), suite_name=f"{src}_silver",
            expectations=[
                gx.expectations.ExpectColumnValuesToNotBeNull(column="title", mostly=0.95),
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
        import great_expectations as gx
        result = validate_dataframe(
            df, suite_name=f"{src}_classify",
            expectations=[gx.expectations.ExpectColumnValuesToNotBeNull(column="relevanceScore")],
        )
        return _observational_result(result)

    @dg.asset_check(asset=_geo, name="geo_resolution_rate")
    def _geo_check(df: pd.DataFrame) -> dg.AssetCheckResult:
        if not getattr(source, "resolves_district", True):
            return dg.AssetCheckResult(
                passed=True,
                metadata={"row_count": len(df), "skipped": "source does not resolve districts"},
            )
        import great_expectations as gx
        result = validate_dataframe(
            df, suite_name=f"{src}_geo",
            expectations=[gx.expectations.ExpectColumnValuesToNotBeNull(column="districtKey", mostly=0.7)],
        )
        return _observational_result(result)

    @dg.asset_check(asset=_temporal, name="temporal_match_ratio")
    def _temporal_check(df: pd.DataFrame) -> dg.AssetCheckResult:
        import great_expectations as gx
        result = validate_dataframe(
            df, suite_name=f"{src}_temporal",
            expectations=[gx.expectations.ExpectColumnValuesToBeInSet(column="matchOutcome", value_set=["new_event", "merged"])],
        )
        merged_ratio = (df["matchOutcome"] == "merged").mean() if len(df) else 0.0
        return _observational_result(result, merged_ratio=round(float(merged_ratio), 3))

    @dg.asset_check(asset=_gold, blocking=True, name="gold_integrity")
    def _gold_check(df: pd.DataFrame) -> dg.AssetCheckResult:
        import great_expectations as gx
        result = validate_dataframe(
            df, suite_name=f"{src}_gold",
            expectations=[
                gx.expectations.ExpectColumnValuesToBeBetween(column="severity", min_value=1, max_value=5),
                gx.expectations.ExpectColumnValuesToNotBeNull(column="eventId"),
            ],
        )
        return _blocking_result(result)

    checks = [_bronze_check, _silver_check, _classify_check, _geo_check, _temporal_check, _gold_check]

    def _stage_counts(context: dg.AssetCheckExecutionContext, metadata_key: str) -> dict[str, int]:
        counts = {stage: 0 for stage in ("bronze", *(["extract"] if extract else []), "silver", *(["context"] if router_on else []))}
        for entry in context.instance.all_logs(
            context.run.run_id, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION,
        ):
            materialization = entry.asset_materialization
            if materialization is None or metadata_key not in materialization.metadata:
                continue
            stage = materialization.asset_key.to_user_string().removeprefix(f"{src}_")
            if stage in counts:
                counts[stage] = cast("int", materialization.metadata[metadata_key].value)
        return counts

    if files is not None:
        @dg.asset_check(
            asset=_push, name="files_complete",
            description="Warns when this run could not store a file of an email, or copy it to quarantine.",
        )
        def _files_check(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
            counts = _stage_counts(context, "files_failed")
            total = sum(counts.values())
            return dg.AssetCheckResult(
                passed=total == 0, severity=dg.AssetCheckSeverity.WARN, metadata={"files_failed": total, **counts},
            )

        checks.append(_files_check)

    if can_quarantine:
        @dg.asset_check(asset=_push, blocking=True, name="quarantine_empty")
        def _quarantine_check(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
            """Red run when this run quarantined anything. On `_push`, the last
            asset, so the batch's good records still went all the way through:
            blocking here fails the run without holding anything back."""
            counts = _stage_counts(context, "quarantined")
            total, rejected = sum(counts.values()), _stage_counts(context, "rejected")["bronze"]
            return dg.AssetCheckResult(
                passed=total == 0 and rejected == 0, severity=dg.AssetCheckSeverity.ERROR,
                metadata={"quarantined": total, "rejected": rejected, **counts},
            )

        checks.append(_quarantine_check)

    job = dg.define_asset_job(
        name=f"{src}_gx",
        selection=[_bronze, *extract_assets, _silver, _classify, *([_route, _context] if router_on else []), _reconcile, _geo, _temporal, _match, _gold, _push],
        # 60 min suits the light signal-drain gx jobs; a document source (ReliefWeb)
        # does PDF parse → chunk-classify → embed → KB write over a whole poll and
        # needs the headroom the weekly build had, so it can override via the source.
        tags=max_runtime_tags(
            getattr(source, "max_runtime_seconds", 3600),
            getattr(source, "run_tags", None),
        ),
    )

    defs = [_bronze, *extract_assets, _silver, _classify, *([_route, _context] if router_on else []), _reconcile, _geo, _temporal, _match, _gold, _push, *checks, job]
    poll_interval_minutes = getattr(source, "poll_interval_minutes", None)
    if poll_interval_minutes is not None:
        defs.append(build_poll_sensor(
            name=f"{src}_gx_poll_sensor",
            job=job,
            default_interval_minutes=poll_interval_minutes,
            default_status=getattr(source, "poll_default_status", dg.DefaultSensorStatus.RUNNING),
        ))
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
