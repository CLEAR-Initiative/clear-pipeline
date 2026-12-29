"""Run/queue health alerting → GlitchTip. Auto-discovered by load_from_defs_folder.

The OOM incident (2026-10-12) was a run stuck in STARTED for days, found only by a
manual dmesg dig. These sensors make that page instead: a run stuck past a
threshold, and any run failure, are reported to GlitchTip."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

import dagster as dg
from dagster._core.events import RunFailureReason

from clear_pipeline.defs.run_limits import MAX_RUNTIME_TAG
from clear_pipeline.llm_telemetry import aggregate_calls, call_messages
from clear_pipeline.providers.metrics import CheckOutcome, push_heartbeat, push_llm_metrics, push_run_metrics
from clear_pipeline.providers.observability import capture_message, init_sentry
from clear_pipeline.signals.config import settings

# The daemon process (which runs these sensors) imports this module — make sure
# GlitchTip is initialised here too, not only via definitions.py.
init_sentry()


def _run_age_start(rec) -> float | None:
    """Timestamp the current in-progress phase began, for a run record.

    A STARTED run uses ``start_time`` (execution start). A run that hasn't
    started executing yet (STARTING) has no ``start_time``, so we fall back to
    ``update_timestamp`` — the last state change, i.e. the transition INTO the
    current status. We deliberately do NOT use ``create_timestamp``: a run can
    sit QUEUED for a long time before it's launched, and that queue wait must
    not count as "stuck" (that would false-alert every run when a backlog
    drains). Returns None when no timestamp is available."""
    if rec.start_time is not None:
        return rec.start_time
    if rec.update_timestamp is not None:
        return rec.update_timestamp.timestamp()
    return None


def _run_threshold_s(run, default_s: int) -> int:
    if getattr(run, "status", None) != dg.DagsterRunStatus.STARTED:
        return default_s
    raw = (getattr(run, "tags", None) or {}).get(MAX_RUNTIME_TAG)
    if raw is None:
        return default_s
    try:
        return max(int(float(raw)), default_s)
    except (TypeError, ValueError):
        return default_s


def stuck_run_alerts(
    records, now_ts: float, threshold_s: int, already_alerted: set[str]
) -> tuple[list[dict], list[str]]:
    """Pure core of the stuck-run sensor, so its behaviour is unit-testable
    without a live Dagster instance.

    Returns ``(alerts, still_stuck)``:
      * ``alerts`` — one message+tags dict per run newly over the threshold
        (i.e. over threshold AND not in ``already_alerted``), ready to send.
      * ``still_stuck`` — every run_id currently over the threshold, to persist
        as the next cursor. A run that has since cleared drops out, so it can
        alert again if it ever gets stuck a second time."""
    alerts: list[dict] = []
    still_stuck: list[str] = []
    for rec in records:
        run = rec.dagster_run
        start = _run_age_start(rec)
        if start is None:
            continue
        age_min = int((now_ts - start) / 60)
        if age_min * 60 < _run_threshold_s(run, threshold_s):
            continue
        still_stuck.append(run.run_id)
        if run.run_id in already_alerted:
            continue  # already paged for this run; don't spam every tick
        alerts.append(
            {
                "message": (
                    f"Dagster run stuck: {run.job_name} in {run.status.value} "
                    f"for {age_min}m (run {run.run_id})"
                ),
                "tags": {
                    "run_id": run.run_id,
                    "job": run.job_name or "unknown",
                    "status": run.status.value,
                    "stuck_minutes": str(age_min),
                },
            }
        )
    return alerts, still_stuck


def oldest_run_age_s(records, now_ts: float) -> float:
    """Age in seconds of the longest in-progress run, 0 when there is none."""
    starts = [start for rec in records if (start := _run_age_start(rec)) is not None]
    return max((now_ts - start for start in starts), default=0.0)


def run_failure_alert(run, failure_message: str) -> dict:
    """Pure core of the run-failure sensor: the GlitchTip message + tags for a
    failed run. Separated so its wording and tags are unit-testable.

    Grouped per job, so every failure of a job is one GlitchTip issue whatever
    the failure message says (#1526)."""
    job = run.job_name or "unknown"
    return {
        "message": f"Dagster run failed: {run.job_name} — {failure_message}",
        "tags": {"run_id": run.run_id, "job": job},
        "fingerprint": ["dagster-run-failed|", job],
    }


# How far back the repeated-failure check looks. A streak longer than this stops
# sending repeated-failure events rather than opening a second issue for it.
FAILURE_STREAK_LOOKBACK = 50
# Rows fetched: the lookback plus slack for runs that finished after the failing
# run before the daemon handled it.
FAILURE_STREAK_FETCH = FAILURE_STREAK_LOOKBACK + 20


# Set on a run that succeeded but wrote ERROR lines to its log (a connector that
# catches a failed fetch, logs it and returns nothing). Its value is the count.
LOGGED_ERRORS_TAG = "clear/logged_errors"


INTERRUPTED_TAG = "clear/interrupted"


def is_interrupted_failure(failure_event) -> bool:
    data = getattr(failure_event, "event_specific_data", None)
    reason = getattr(data, "failure_reason", None)
    if reason is not None:
        return reason == RunFailureReason.UNEXPECTED_TERMINATION
    message = getattr(failure_event, "message", "") or ""
    return "No user initiated termination request was found" in message


def logged_errors(entries) -> list[str]:
    """The ERROR-level log lines of a run, from its event-log entries.

    Dagster's own events are left out: a step that failed and then passed on a
    retry is not a logged error."""
    messages = []
    for entry in entries:
        if entry.dagster_event is not None:
            continue
        level = entry.level
        if isinstance(level, str):
            level = logging.getLevelNamesMapping().get(level.upper(), 0)
        if level >= logging.ERROR:
            messages.append(entry.user_message)
    return messages


def run_is_bad(run, interrupted_ids=()) -> bool:
    """True for a run that failed, or that succeeded with errors in its log."""
    tags = getattr(run, "tags", None) or {}
    if run.run_id in interrupted_ids or INTERRUPTED_TAG in tags:
        return False
    if run.status == dg.DagsterRunStatus.FAILURE:
        return True
    return LOGGED_ERRORS_TAG in tags


def alert_day(records, run_id: str | None, now_ts: float) -> str:
    """The UTC date the run ``run_id`` ended on (today when that is unknown).

    Taken from the run, not the clock, so a callback handled late lands on the
    issue of the day the run belongs to."""
    ended = None
    for rec in records:
        if rec.dagster_run.run_id == run_id:
            ended = getattr(rec, "end_time", None)
            break
    return datetime.fromtimestamp(ended or now_ts, UTC).date().isoformat()


def streak_head(records, run_id: str, interrupted_ids=()) -> str:
    """The newest run of the unbroken block of bad runs that ``run_id`` is in.

    ``records`` are newest first. The success and failure sensors have their own
    cursors, so a run can be tagged as bad after the failure that followed it was
    handled: that failure saw a streak of one and sent nothing. Counting from the
    head of the block, not from the run in hand, sends the alert then. It is the
    same issue (same streak start, and the head's day), so a repeat adds an event
    and posts nothing new. ``run_id`` itself when it is not in ``records`` or is not
    a bad run."""
    runs = [rec.dagster_run for rec in records]
    ids = [run.run_id for run in runs]
    if run_id not in ids:
        return run_id
    head = ids.index(run_id)
    if not run_is_bad(runs[head], interrupted_ids):
        return run_id
    while head > 0 and run_is_bad(runs[head - 1], interrupted_ids):
        head -= 1
    return ids[head]


def failure_streak(records, run_id: str | None = None, fetched: int | None = None, interrupted_ids=()) -> tuple[int, str | None]:
    """Consecutive bad runs of a job ending at the run ``run_id``, newest first.

    A bad run failed, or succeeded with errors in its log (:func:`run_is_bad`).

    ``records`` are the job's finished runs, newest first. Runs newer than
    ``run_id`` are ignored: the daemon can handle a failure after a later run has
    already succeeded, and that success must not hide the streak the failure
    belongs to. With no ``run_id`` (or one not in ``records``) the streak is
    counted from the newest run.

    ``fetched`` is the query's limit: when ``records`` is that long, older runs
    may exist, so a streak that runs to the end of ``records`` has an unknown
    start (a delayed callback must not take a cut-off history for a new streak).

    Returns ``(count, first_run_id)``: how many runs failed in a row, and the run
    id where that streak began (None when its start is unknown: past the
    lookback, or cut off by the query)."""
    records = list(records)
    truncated = fetched is not None and len(records) >= fetched
    ids = [rec.dagster_run.run_id for rec in records]
    if run_id is not None and run_id in ids:
        records = records[ids.index(run_id):]
    count = 0
    first = None
    for rec in records[:FAILURE_STREAK_LOOKBACK]:
        if not run_is_bad(rec.dagster_run, interrupted_ids):
            return count, first
        count += 1
        first = rec.dagster_run.run_id
    window = records[:FAILURE_STREAK_LOOKBACK]
    if count >= FAILURE_STREAK_LOOKBACK or (truncated and count == len(window)):
        return count, None
    return count, first


def repeated_failure_alert(
    run, streak: int, streak_start: str | None, failure_message: str, day: str, *, failed: bool = True
) -> dict | None:
    """The louder alert for a job whose last two or more runs were bad.

    One GlitchTip issue per streak per UTC day (fingerprinted on the run the
    streak began with, and ``day``). The "new issue" alert rule therefore posts
    it on the second bad run in a row, and again on the first bad run of each
    later day: a job that stays broken is reported every day until it recovers.
    A job that recovers and breaks again starts a new streak and alerts again.

    None when the streak is under two. Past the lookback the streak's start is
    unknown; the fingerprint then carries ``long-streak`` in its place, so the
    daily alert carries on. ``failed`` is False when the run succeeded and only
    logged errors."""
    if streak < 2:
        return None
    job = run.job_name or "unknown"
    count = str(streak)
    what = "failed its" if failed else "logged errors on its"
    return {
        "message": f"Dagster job failing repeatedly: {job} {what} last {count} runs — {failure_message}",
        "tags": {"run_id": run.run_id, "job": job, "failure_streak": count},
        "fingerprint": ["dagster-repeated-failure|", job, "|", streak_start or "long-streak", "|day=", day],
    }


def _interrupted_ids(instance, records) -> set[str]:
    ids: set[str] = set()
    for rec in records:
        run = rec.dagster_run
        if run.status != dg.DagsterRunStatus.FAILURE:
            continue
        if INTERRUPTED_TAG in (getattr(run, "tags", None) or {}):
            ids.add(run.run_id)
            continue
        events = instance.all_logs(run.run_id, of_type=dg.DagsterEventType.PIPELINE_FAILURE)
        event = events[-1].dagster_event if events else None
        if event is not None and is_interrupted_failure(event):
            ids.add(run.run_id)
    return ids


def _send_repeated_alert(context, run, message: str, *, failed: bool) -> None:
    """Send the repeated-failure alert when ``run`` extends a streak of bad runs."""
    records = context.instance.get_run_records(
        filters=dg.RunsFilter(
            job_name=run.job_name,
            statuses=[dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE],
        ),
        limit=FAILURE_STREAK_FETCH,
        order_by="update_timestamp",
    )
    interrupted = _interrupted_ids(context.instance, records)
    head = streak_head(records, run.run_id, interrupted)
    streak, streak_start = failure_streak(records, head, FAILURE_STREAK_FETCH, interrupted)
    day = alert_day(records, head, datetime.now(UTC).timestamp())
    repeated = repeated_failure_alert(run, streak, streak_start, message, day, failed=failed)
    if repeated:
        capture_message(
            repeated["message"], level="fatal", fingerprint=repeated["fingerprint"], **repeated["tags"]
        )


@dg.sensor(
    name="stuck_run_monitor_sensor",
    minimum_interval_seconds=300,
    # Without this Dagster ships the sensor STOPPED and the deploy never starts
    # it, so no stuck-run alerts ever fire — RUNNING makes it live on deploy.
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def stuck_run_monitor_sensor(context: dg.SensorEvaluationContext) -> dg.SkipReason:
    """Alert when a run has been STARTED/STARTING longer than
    ``settings.stuck_run_alert_minutes`` — catches OOM-orphaned runs, launch
    stalls, and hangs that would otherwise pin the queue unnoticed.

    Alerts once per run (deduped via the cursor), and re-arms a run_id only after
    it clears, so a genuinely long run doesn't re-page every tick."""
    threshold_s = settings.stuck_run_alert_minutes * 60
    now = datetime.now(UTC).timestamp()
    already_alerted: set[str] = set(json.loads(context.cursor) if context.cursor else [])

    records = context.instance.get_run_records(
        filters=dg.RunsFilter(
            statuses=[dg.DagsterRunStatus.STARTED, dg.DagsterRunStatus.STARTING]
        ),
        limit=500,
    )

    alerts, still_stuck = stuck_run_alerts(records, now, threshold_s, already_alerted)
    for alert in alerts:
        capture_message(alert["message"], level="error", **alert["tags"])

    # Keep only currently-still-stuck ids so a resolved run can re-alert if it
    # ever gets stuck again.
    context.update_cursor(json.dumps(still_stuck))
    # Heartbeat: this tick is the daemon's proof of life. A stale timestamp means
    # the daemon (or its host) is down; a growing age means an orphaned run.
    push_heartbeat(len(records), oldest_run_age_s(records, now))
    return dg.SkipReason(
        f"{len(records)} in-progress; {len(still_stuck)} stuck > "
        f"{settings.stuck_run_alert_minutes}m, {len(alerts)} newly alerted"
    )


@dg.run_failure_sensor(
    name="run_failure_glitchtip_sensor",
    # As above: RUNNING so failures are reported from the moment of deploy.
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def run_failure_glitchtip_sensor(context: dg.RunFailureSensorContext) -> None:
    """Report every run failure to GlitchTip with run id + job + reason, and
    raise a fatal repeated-failure alert when the job's previous run failed too."""
    run = context.dagster_run
    if is_interrupted_failure(context.failure_event):
        context.instance.add_run_tags(run.run_id, {INTERRUPTED_TAG: "1"})
        return
    message = context.failure_event.message
    alert = run_failure_alert(run, message)
    capture_message(alert["message"], level="error", fingerprint=alert["fingerprint"], **alert["tags"])
    if not run.job_name:
        return
    _send_repeated_alert(context, run, message, failed=True)


@dg.run_status_sensor(
    name="run_logged_errors_glitchtip_sensor",
    run_status=dg.DagsterRunStatus.SUCCESS,
    # As above: RUNNING so it is live from the moment of deploy.
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def run_logged_errors_glitchtip_sensor(context: dg.RunStatusSensorContext) -> None:
    """Catch the job that is broken but never fails: a run that succeeded with
    ERROR lines in its log.

    Each line is already one GlitchTip event, grouped per job + step, so only
    the first ever posts an alert. This sensor tags the run, so the streak counts
    it, and sends the repeated-failure alert when the run before was bad too."""
    run = context.dagster_run
    if not run.job_name:
        return
    errors = logged_errors(context.instance.all_logs(run.run_id))
    if not errors:
        return
    context.instance.add_run_tags(run.run_id, {LOGGED_ERRORS_TAG: str(len(errors))})
    _send_repeated_alert(context, run, errors[-1], failed=False)


def check_outcomes(events) -> list[CheckOutcome]:
    """Asset-check (GX gate) results from a run's event-log entries."""
    outcomes = []
    for entry in events:
        ev = entry.dagster_event
        if ev is None or ev.event_type != dg.DagsterEventType.ASSET_CHECK_EVALUATION:
            continue
        data = ev.event_specific_data
        outcomes.append(
            CheckOutcome(
                asset="/".join(data.asset_key.path),
                check=data.check_name,
                passed=bool(data.passed),
                severity=data.severity.value,
            )
        )
    return outcomes


def is_latest_finished(latest_records, run_id: str) -> bool:
    """True when `run_id` is the job's most recent finished run (or none is known).

    The success and failure sensors have independent cursors, so an older
    success can be evaluated after a newer failure was pushed. Pushing it would
    replace the newer run's metrics; the newer run's own sensor tick covers it."""
    return not latest_records or latest_records[0].dagster_run.run_id == run_id


def _push_for_run(context: dg.RunStatusSensorContext, success: bool) -> None:
    run = context.dagster_run
    job = run.job_name or "unknown"
    record = context.instance.get_run_record_by_id(run.run_id)
    finished_at = record.end_time if record and record.end_time else None
    push_llm_metrics(
        job, run.run_id,
        aggregate_calls(call_messages(context.instance.all_logs(run.run_id))),
        finished_at,
    )
    duration = None
    if record and record.end_time and record.start_time:
        duration = record.end_time - record.start_time
    if run.job_name:
        # SUCCESS/FAILURE only: a newer cancelled run has no sensor to push it,
        # so it must not suppress an older success.
        latest = context.instance.get_run_records(
            filters=dg.RunsFilter(
                job_name=run.job_name,
                statuses=[dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE],
            ),
            limit=1,
            order_by="update_timestamp",
        )
        if not is_latest_finished(latest, run.run_id):
            return
    events = context.instance.all_logs(run.run_id, of_type=dg.DagsterEventType.ASSET_CHECK_EVALUATION)
    push_run_metrics(job, success, duration, check_outcomes(events), finished_at)


@dg.run_status_sensor(
    name="run_success_metrics_sensor",
    run_status=dg.DagsterRunStatus.SUCCESS,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def run_success_metrics_sensor(context: dg.RunStatusSensorContext) -> None:
    """Push duration + GX gate outcomes of every successful run to the Pushgateway."""
    _push_for_run(context, success=True)


@dg.run_status_sensor(
    name="run_failure_metrics_sensor",
    run_status=dg.DagsterRunStatus.FAILURE,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def run_failure_metrics_sensor(context: dg.RunStatusSensorContext) -> None:
    """Same for failed runs (gates that ran before the failure are included)."""
    _push_for_run(context, success=False)
