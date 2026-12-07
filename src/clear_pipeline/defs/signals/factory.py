"""Per-source INGEST factory — turn a polled ``SignalSource`` connector into its
ingest asset + poll sensor.

The pipeline is stage-based: ingest is per-source (each source has its own API and
poll cadence), but classify → group → alert → translate are shared, source-agnostic
stage assets (see ``stages.py``). So this factory only builds the ingest half; a
non-polled (manual) source builds nothing here — its signals are created directly
in clear-api and picked up by the shared classify_group stage.

**Add a data source = add a connector to ``connectors.CONNECTORS``.**

Ingest absorbs the Celery ``poll_<source>`` + ``ingest_signal`` steps: poll → write
raw blob to the lake → ``createSignal(status=NEW, rawS3Key=…)``. The poll cadence is
a sensor (``poll_sensor.py``), default from the source's ``poll_interval_minutes``
and editable live from the Dagster UI. Ships STOPPED for the big-bang cutover.

No ``from __future__ import annotations`` — Dagster inspects the ``context``
annotation on the ingest asset.
"""

from datetime import UTC, datetime

import dagster as dg

from clear_pipeline.defs.run_limits import max_runtime_tags
from clear_pipeline.defs.signals import lake
from clear_pipeline.defs.signals.connectors import SignalSource, as_poll_result
from clear_pipeline.defs.signals.poll_sensor import build_poll_sensor
from clear_pipeline.providers.clear_api import create_signal, dagster_run_id, pipeline_run, update_signal_content
from clear_pipeline.signals.config import settings


def build_source_assets(connector: SignalSource) -> list:
    """Return a polled source's ingest defs — ``[raw_<src> asset, poll_sensor]``.
    A non-polled (manual) source returns ``[]`` (no ingest; the shared stages pick
    up its clear-api signals)."""
    if not connector.polled:
        return []

    src = connector.source
    ingest_name = f"raw_{src}"

    @dg.asset(
        name=ingest_name,
        group_name=src,
        description=f"Poll {src} → write raw blobs to the S3 lake + createSignal(status=NEW).",
    )
    def _ingest(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        poll_started = datetime.now(UTC)

        since = connector.last_synced()

        poll = as_poll_result(connector.poll(since))
        records = poll.records
        if not poll.complete:
            context.log.warning(
                "[%s] poll incomplete (%s) — holding the watermark at %s so the "
                "unread window is polled again next tick",
                src, poll.detail or "some upstream requests failed",
                since.isoformat() if since else "initial lookback",
            )

        if not poll.complete and since is None and poll.window_start is not None:
            connector.set_watermark(poll.window_start)
            context.log.info(
                "[%s] pinned the backfill window start at %s", src, poll.window_start.isoformat()
            )

        if not records:
            context.log.info("[%s] no new signals", src)
            return dg.MaterializeResult(
                metadata={"signals_created": 0, "poll_complete": poll.complete}
            )

        s3 = lake.s3_client()
        bucket = settings.s3_bucket
        api_source_id = connector.api_source_id()
        created = failed = 0
        for record in records:
            external_id = key = None
            try:
                external_id = connector.external_id(record)
                key = lake.raw_key(src, connector.published_at(record), external_id)
                lake.write_raw(s3, bucket, key, connector.raw_bytes(record))
                input_data = connector.to_signal_input(record, api_source_id)
                input_data["rawS3Key"] = key
                with pipeline_run(run_id=dagster_run_id(context)):
                    created_signal = create_signal(input_data)
                update_input = connector.to_content_update_input(input_data, created_signal)
                if update_input is not None:
                    update_signal_content(update_input)
                connector.post_create(record)
                created += 1
            except Exception as exc:  # noqa: BLE001 — isolate one record's failure
                http_status = None
                response = getattr(exc, "response", None)
                if isinstance(response, dict):
                    http_status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                context.log.exception(
                    "[%s] failed to ingest a record (external_id=%s key=%s http_status=%s)",
                    src, external_id, key, http_status,
                )
                failed += 1

        if failed == 0 and created and poll.complete:
            connector.set_watermark(poll_started)
        elif failed:
            context.log.warning(
                "[%s] %d record(s) failed — watermark held for retry next poll", src, failed
            )

        context.log.info("[%s] created %d signals (failed %d)", src, created, failed)
        return dg.MaterializeResult(
            metadata={
                "signals_created": created,
                "failed": failed,
                "poll_complete": poll.complete,
            }
        )

    ingest_job = dg.define_asset_job(
        name=f"{src}_ingest", selection=[_ingest], tags=max_runtime_tags(1800)
    )
    poll_sensor = build_poll_sensor(
        name=f"{src}_poll_sensor",
        job=ingest_job,
        default_interval_minutes=connector.poll_interval_minutes,
    )
    return [_ingest, poll_sensor]
