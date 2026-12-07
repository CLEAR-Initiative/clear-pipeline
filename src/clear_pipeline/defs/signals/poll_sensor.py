import json
import time
from collections.abc import Callable

import dagster as dg

_WAITING_STATUSES = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
]

_TICK_SECONDS = 30


def build_poll_sensor(
    *,
    name: str,
    job,
    default_interval_minutes: int,
    default_status: dg.DefaultSensorStatus = dg.DefaultSensorStatus.STOPPED,
    skip_when: Callable[[], str | None] | None = None,
):
    @dg.sensor(
        name=name,
        job=job,
        minimum_interval_seconds=_TICK_SECONDS,
        default_status=default_status,
    )
    def _poll_sensor(context: dg.SensorEvaluationContext):
        reason = skip_when() if skip_when is not None else None
        if reason:
            yield dg.SkipReason(reason)
            return

        state = json.loads(context.cursor) if context.cursor else {}
        interval_minutes = int(state.get("interval_minutes", default_interval_minutes))
        last_run = float(state.get("last_run", 0.0))

        now = time.time()
        wait = interval_minutes * 60 - (now - last_run)
        if wait > 0:
            yield dg.SkipReason(
                f"{int(wait)}s until next poll (interval={interval_minutes}m)"
            )
            return

        waiting = context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job.name, statuses=_WAITING_STATUSES),
            limit=1,
        )
        if waiting:
            run = waiting[0].dagster_run
            yield dg.SkipReason(
                f"run {run.run_id[:8]} of {job.name} is still {run.status.value.lower()} "
                "— not queueing another"
            )
            return

        context.update_cursor(
            json.dumps({"interval_minutes": interval_minutes, "last_run": now})
        )
        yield dg.RunRequest(run_key=str(int(now)))

    return _poll_sensor
