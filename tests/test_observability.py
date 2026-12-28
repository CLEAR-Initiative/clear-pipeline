"""GlitchTip/Sentry reporting must be a safe no-op without a DSN, and the
run-health sensors must be registered so a stuck/failed run pages next time."""

import http.server
import threading
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace

import dagster as dg
import sentry_sdk
import sentry_sdk.transport
from dagster._core.events import RunFailureReason

import clear_pipeline.definitions as definitions
from clear_pipeline.defs import observability as observability_defs
from clear_pipeline.defs.run_limits import MAX_RUNTIME_TAG
from clear_pipeline.providers import idmc, metrics, observability

NOW = 1_000_000.0  # fixed "now" for deterministic ages
THRESHOLD_S = 30 * 60


def _record(run_id, *, started_min_ago=None, starting_min_ago=None, queued_min_ago=None, job="translate_job", tags=None):
    """A fake RunRecord. `started_min_ago` sets start_time (an executing run);
    `starting_min_ago` sets update_timestamp with no start_time (a run still
    launching); `queued_min_ago` sets create_timestamp (the long queue wait the
    sensor must ignore)."""
    start_time = NOW - started_min_ago * 60 if started_min_ago is not None else None
    update_ts = (
        datetime.fromtimestamp(NOW - starting_min_ago * 60, UTC) if starting_min_ago is not None else None
    )
    create_ts = (
        datetime.fromtimestamp(NOW - queued_min_ago * 60, UTC) if queued_min_ago is not None else None
    )
    status = dg.DagsterRunStatus.STARTED if started_min_ago is not None else dg.DagsterRunStatus.STARTING
    run = SimpleNamespace(run_id=run_id, job_name=job, status=status, tags=tags or {})
    return SimpleNamespace(
        dagster_run=run, start_time=start_time, update_timestamp=update_ts, create_timestamp=create_ts
    )


def test_init_sentry_is_noop_without_dsn(monkeypatch):
    monkeypatch.setattr(observability.settings, "sentry_dsn", "")
    monkeypatch.setattr(observability, "_initialized", False)
    # Must not raise, and must not create a sentry client.
    observability.init_sentry()
    assert observability._initialized is True


def test_capture_message_never_raises_without_init(monkeypatch):
    # Even if sentry isn't initialised, a capture call must be a quiet no-op.
    monkeypatch.setattr(observability, "_initialized", False)
    observability.capture_message("x", level="error", run_id="r1", job="translate_job")


def test_run_health_sensors_are_registered():
    defs = definitions.defs()
    names = {s.name for s in defs.sensors}
    assert "stuck_run_monitor_sensor" in names
    assert "run_failure_glitchtip_sensor" in names
    assert "run_logged_errors_glitchtip_sensor" in names
    assert {"run_success_metrics_sensor", "run_failure_metrics_sensor"} <= names


def test_global_executor_is_in_process():
    # The OOM fix: one process per run (no per-step subprocess).
    defs = definitions.defs()
    assert "in_process" in defs.executor.name


def test_all_job_snapshots_build():
    # Building a job snapshot validates each job's default run config against
    # the active executor — the exact step that failed when a job still pinned
    # `execution.multiprocess` after the switch to the in_process executor
    # (in_process has no `multiprocess` config key). Guards against any job
    # shipping run config the global executor can't accept.
    defs = definitions.defs()
    jobs = defs.resolve_all_job_defs()
    assert jobs
    for job in jobs:
        job.get_job_snapshot_id()


def test_sensors_run_on_deploy():
    # Both health sensors must ship RUNNING, or no alert ever fires.
    defs = definitions.defs()
    by_name = {s.name: s for s in defs.sensors}
    for name in ("stuck_run_monitor_sensor", "run_failure_glitchtip_sensor", "run_logged_errors_glitchtip_sensor"):
        assert by_name[name].default_status is dg.DefaultSensorStatus.RUNNING


def test_stuck_alerts_fire_only_past_the_threshold():
    records = [
        _record("fresh", started_min_ago=29),  # just under → no alert
        _record("stuck", started_min_ago=31),  # just over → alert
    ]
    alerts, still_stuck = observability_defs.stuck_run_alerts(records, NOW, THRESHOLD_S, set())
    assert still_stuck == ["stuck"]
    assert [a["tags"]["run_id"] for a in alerts] == ["stuck"]
    tags = alerts[0]["tags"]
    assert tags == {"run_id": "stuck", "job": "translate_job", "status": "STARTED", "stuck_minutes": "31"}
    assert "stuck" in alerts[0]["message"] and "31m" in alerts[0]["message"]


def test_stuck_alert_respects_per_run_max_runtime():
    records = [
        _record("heavy_under", started_min_ago=60, job="reliefweb_gx", tags={MAX_RUNTIME_TAG: "21600"}),
        _record("heavy_over", started_min_ago=400, job="reliefweb_gx", tags={MAX_RUNTIME_TAG: "21600"}),
        _record("short_tag", started_min_ago=20, job="idmc_gx", tags={MAX_RUNTIME_TAG: "600"}),
        _record("plain", started_min_ago=60),
    ]
    alerts, still_stuck = observability_defs.stuck_run_alerts(records, NOW, THRESHOLD_S, set())
    assert set(still_stuck) == {"heavy_over", "plain"}
    assert {a["tags"]["run_id"] for a in alerts} == {"heavy_over", "plain"}


def test_stuck_alert_starting_run_ignores_runtime_cap():
    records = [
        _record("stalled_launch", starting_min_ago=31, job="reliefweb_gx", tags={MAX_RUNTIME_TAG: "21600"}),
    ]
    alerts, still_stuck = observability_defs.stuck_run_alerts(records, NOW, THRESHOLD_S, set())
    assert [a["tags"]["run_id"] for a in alerts] == ["stalled_launch"]


def test_stuck_alerts_dedupe_on_repeated_ticks():
    records = [_record("stuck", started_min_ago=45)]
    # First tick alerts and records the run in the cursor.
    alerts1, cursor1 = observability_defs.stuck_run_alerts(records, NOW, THRESHOLD_S, set())
    assert [a["tags"]["run_id"] for a in alerts1] == ["stuck"]
    # Second tick with that cursor: still stuck, but no new alert (no spam).
    alerts2, cursor2 = observability_defs.stuck_run_alerts(records, NOW, THRESHOLD_S, set(cursor1))
    assert alerts2 == []
    assert cursor2 == ["stuck"]


def test_cleared_runs_drop_out_of_the_cursor():
    # A run previously alerted that is no longer in-progress isn't in `records`,
    # so it must drop from the cursor — letting it alert again if it re-sticks.
    records = [_record("stuck", started_min_ago=45)]
    _, still_stuck = observability_defs.stuck_run_alerts(records, NOW, THRESHOLD_S, {"gone", "stuck"})
    assert "gone" not in still_stuck
    assert still_stuck == ["stuck"]


def test_queue_wait_is_not_counted_as_stuck():
    # A run that sat QUEUED for an hour and only just transitioned to STARTING
    # must not alert: age is measured from the STARTING transition, not creation.
    records = [_record("draining", starting_min_ago=2, queued_min_ago=90)]
    alerts, still_stuck = observability_defs.stuck_run_alerts(records, NOW, THRESHOLD_S, set())
    assert alerts == []
    assert still_stuck == []


def test_a_genuinely_stalled_launch_still_alerts():
    # But a run stuck IN STARTING past the threshold (no start_time) does alert.
    records = [_record("stalled_launch", starting_min_ago=40)]
    alerts, still_stuck = observability_defs.stuck_run_alerts(records, NOW, THRESHOLD_S, set())
    assert [a["tags"]["run_id"] for a in alerts] == ["stalled_launch"]
    assert alerts[0]["tags"]["status"] == "STARTING"
    assert still_stuck == ["stalled_launch"]


def test_run_failure_alert_message_and_tags():
    run = SimpleNamespace(run_id="r-42", job_name="reliefweb_weekly_knowledgebase")
    alert = observability_defs.run_failure_alert(run, "step crashed: OOM")
    assert alert["tags"] == {"run_id": "r-42", "job": "reliefweb_weekly_knowledgebase"}
    assert alert["message"] == "Dagster run failed: reliefweb_weekly_knowledgebase — step crashed: OOM"


def test_run_failure_alert_falls_back_when_job_name_missing():
    run = SimpleNamespace(run_id="r-1", job_name=None)
    alert = observability_defs.run_failure_alert(run, "boom")
    assert alert["tags"]["job"] == "unknown"


def _meta(**overrides):
    meta = {
        "run_id": "e209a4cf-7912-4877-b4e8-93b9e18cf29b",
        "job_name": "iom_dtm_flash_alerts_gx",
        "step_key": "iom_dtm_flash_alerts_silver",
        "resource_name": None,
        "dagster_event": SimpleNamespace(event_type=dg.DagsterEventType.STEP_FAILURE),
        "orig_message": 'Execution of step "iom_dtm_flash_alerts_silver" failed.',
    }
    meta.update(overrides)
    return meta


def test_dagster_log_fingerprint_ignores_the_run_id():
    a = observability.dagster_log_fingerprint(_meta())
    b = observability.dagster_log_fingerprint(_meta(run_id="2efaa9b2-0383-4bda-a790-dd7e8e6bc9ed"))
    assert a == b
    assert "e209a4cf" not in "".join(a)
    assert a[1:4] == ["job=iom_dtm_flash_alerts_gx|", "step=iom_dtm_flash_alerts_silver|", "event=STEP_FAILURE|"]


def test_dagster_log_fingerprint_strips_ids_from_the_message_and_splits_by_step():
    a = observability.dagster_log_fingerprint(_meta(orig_message="Run 42064586-759f-4ed8-a1ba-b10dc4bfdea8 wrote 41 rows"))
    b = observability.dagster_log_fingerprint(_meta(orig_message="Run 9e59b22c-f8de-4d41-9938-0f7789c33025 wrote 41 rows"))
    assert a == b
    other_step = observability.dagster_log_fingerprint(_meta(step_key="iom_dtm_flash_alerts_push"))
    assert other_step != a


def test_non_dagster_events_pass_through_unchanged():
    event = {"message": "plain"}
    assert observability.group_events(event, {}) == {"message": "plain"}
    record = SimpleNamespace()  # a log record with no dagster_meta
    assert "fingerprint" not in observability.group_events({"m": 1}, {"log_record": record})


def test_dagster_log_events_get_a_fingerprint_and_tags():
    record = SimpleNamespace(dagster_meta=_meta())
    event = observability.group_events({"message": "x"}, {"log_record": record})
    assert event["fingerprint"][0] == "dagster-log|"
    assert event["tags"] == {
        "job": "iom_dtm_flash_alerts_gx",
        "step": "iom_dtm_flash_alerts_silver",
        "run_id": "e209a4cf-7912-4877-b4e8-93b9e18cf29b",
    }


def _exc_event(value, *, exc_type="BadRequestError", function="request", filename="anthropic/_base_client.py"):
    return {
        "exception": {
            "values": [
                {
                    "type": exc_type,
                    "value": value,
                    "stacktrace": {"frames": [{"filename": filename, "function": function, "lineno": 1195}]},
                }
            ]
        }
    }


_CREDIT = (
    "Error code: 400 - {'type': 'error', 'error': {'type': 'invalid_request_error', "
    "'message': 'Your credit balance is too low to access the Anthropic API.'}, "
    "'request_id': 'req_011Ci54ZgMto828b5cjPcKxc'}"
)


def test_exceptions_differing_only_by_request_id_group_together():
    a = observability.exception_fingerprint(_exc_event(_CREDIT))
    b = observability.exception_fingerprint(
        _exc_event(_CREDIT.replace("req_011Ci54ZgMto828b5cjPcKxc", "req_011Ci54ZpK8LYPcVoE9dtcaR"))
    )
    assert a == b
    assert a is not None
    assert "req_011Ci54ZgMto828b5cjPcKxc" not in "".join(a)


def test_exception_fingerprint_separates_type_message_and_call_site():
    base = observability.exception_fingerprint(_exc_event(_CREDIT))
    assert base != observability.exception_fingerprint(_exc_event(_CREDIT, exc_type="RateLimitError"))
    assert base != observability.exception_fingerprint(_exc_event("Error code: 400 - rate limit"))
    assert base != observability.exception_fingerprint(_exc_event(_CREDIT, function="_post"))


def test_exception_fingerprint_ignores_the_line_number():
    event = _exc_event(_CREDIT)
    moved = _exc_event(_CREDIT)
    moved["exception"]["values"][0]["stacktrace"]["frames"][0]["lineno"] = 1301
    assert observability.exception_fingerprint(event) == observability.exception_fingerprint(moved)


def test_exception_events_get_a_fingerprint_through_the_hook():
    event = observability.group_events(_exc_event(_CREDIT), {})
    assert event["fingerprint"][0] == "exception|"
    assert event["fingerprint"][1] == "type=BadRequestError|"
    assert event["fingerprint"][2] == "at=anthropic/_base_client.py:request|"


def test_a_fingerprint_the_caller_already_set_wins():
    event = _exc_event(_CREDIT) | {"fingerprint": ["mine"]}
    assert observability.group_events(event, {})["fingerprint"] == ["mine"]


def test_malformed_exception_payloads_never_raise():
    for event in ({"exception": None}, {"exception": {}}, {"exception": {"values": []}},
                  {"exception": {"values": ["not-a-dict"]}}, {"exception": {"values": [{"type": "E"}]}}):
        assert observability.group_events(dict(event), {}) is not None


def test_normalise_keeps_step_keys_and_job_names_intact():
    for name in ("idmc_push_quarantine_empty", "iom_dtm_flash_alerts_silver", "location_metadata_daily"):
        assert observability._normalise(name) == name


def test_run_failure_alert_is_grouped_per_job():
    run = SimpleNamespace(run_id="r-42", job_name="idmc_gx")
    assert observability_defs.run_failure_alert(run, "a")["fingerprint"] == ["dagster-run-failed|", "idmc_gx"]


def _fevent(reason=None, message=""):
    data = SimpleNamespace(failure_reason=reason) if reason is not None else None
    return SimpleNamespace(event_specific_data=data, message=message)


def test_interrupted_failure_detected_by_reason():
    event = _fevent(RunFailureReason.UNEXPECTED_TERMINATION, "Execution was interrupted unexpectedly.")
    assert observability_defs.is_interrupted_failure(event) is True


def test_genuine_step_failure_is_not_interrupted():
    event = _fevent(RunFailureReason.STEP_FAILURE, 'Execution of step "silver" failed.')
    assert observability_defs.is_interrupted_failure(event) is False


def test_run_monitoring_reap_still_pages():
    event = _fevent(None, "Exceeded maximum runtime of 21600 seconds.")
    assert observability_defs.is_interrupted_failure(event) is False


def test_interrupted_failure_message_fallback():
    event = _fevent(
        None, "Execution was interrupted unexpectedly. No user initiated termination request was found, treating as failure."
    )
    assert observability_defs.is_interrupted_failure(event) is True


def test_run_is_bad_excludes_an_interrupted_run():
    tag = observability_defs.INTERRUPTED_TAG
    failed = SimpleNamespace(run_id="f", status=dg.DagsterRunStatus.FAILURE, tags={})
    interrupted = SimpleNamespace(run_id="i", status=dg.DagsterRunStatus.FAILURE, tags={tag: "1"})
    assert observability_defs.run_is_bad(failed) is True
    assert observability_defs.run_is_bad(interrupted) is False
    assert observability_defs.run_is_bad(failed, {"f"}) is False


def test_an_interrupted_run_breaks_a_failure_streak_via_tag():
    records = [
        _finished("r3", True),
        _finished("r2", True, interrupted=True),
        _finished("r1", True),
    ]
    assert observability_defs.failure_streak(records, "r3") == (1, "r3")


def test_failure_streak_honors_the_interrupted_set():
    records = [_finished("r3", True), _finished("r2", True), _finished("r1", True)]
    assert observability_defs.failure_streak(records, "r3", interrupted_ids={"r2"}) == (1, "r3")
    assert observability_defs.streak_head(records, "r1", interrupted_ids={"r2"}) == "r1"


def test_interrupted_ids_reads_each_failure_event():
    logs = {
        "i": [SimpleNamespace(dagster_event=_fevent(RunFailureReason.UNEXPECTED_TERMINATION, "x"))],
        "s": [SimpleNamespace(dagster_event=_fevent(RunFailureReason.STEP_FAILURE, "boom"))],
    }
    instance = SimpleNamespace(all_logs=lambda run_id, of_type=None: logs.get(run_id, []))
    records = [
        _finished("i", True),
        _finished("s", True),
        _finished("tagged", True, interrupted=True),
        _finished("ok", False),
    ]
    assert observability_defs._interrupted_ids(instance, records) == {"i", "tagged"}


DAY = "2026-11-26"
DAY_TS = datetime(2026, 11, 26, 5, 38, tzinfo=UTC).timestamp()


def _finished(run_id, failed, *, logged_errors=False, interrupted=False, end_time=DAY_TS):
    status = dg.DagsterRunStatus.FAILURE if failed else dg.DagsterRunStatus.SUCCESS
    tags = {observability_defs.LOGGED_ERRORS_TAG: "1"} if logged_errors else {}
    if interrupted:
        tags[observability_defs.INTERRUPTED_TAG] = "1"
    return SimpleNamespace(dagster_run=SimpleNamespace(run_id=run_id, status=status, tags=tags), end_time=end_time)


def _repeated_fp(job, start, day=DAY):
    return ["dagster-repeated-failure|", job, "|", start, "|day=", day]


def test_failure_streak_counts_a_success_that_logged_errors():
    records = [
        _finished("r3", False, logged_errors=True),
        _finished("r2", True),
        _finished("r1", False, logged_errors=True),
        _finished("r0", False),
    ]
    assert observability_defs.failure_streak(records, "r3") == (3, "r1")


def test_alert_day_is_the_day_the_run_ended_not_today():
    records = [_finished("r2", True), _finished("r1", True, end_time=DAY_TS - 86400)]
    assert observability_defs.alert_day(records, "r1", DAY_TS) == "2026-11-25"
    assert observability_defs.alert_day(records, "gone", DAY_TS) == DAY


def test_logged_errors_keeps_error_lines_and_skips_dagster_events():
    entries = [
        SimpleNamespace(dagster_event=None, level=20, user_message="fetching"),
        SimpleNamespace(dagster_event=None, level=40, user_message="feed request failed"),
        SimpleNamespace(dagster_event=None, level="CRITICAL", user_message="worse"),
        SimpleNamespace(dagster_event=object(), level=40, user_message="STEP_FAILURE, then retried"),
    ]
    assert observability_defs.logged_errors(entries) == ["feed request failed", "worse"]


def test_failure_streak_counts_leading_failures_newest_first():
    records = [_finished("r3", True), _finished("r2", True), _finished("r1", False), _finished("r0", True)]
    assert observability_defs.failure_streak(records) == (2, "r2")
    assert observability_defs.failure_streak([_finished("r1", True)]) == (1, "r1")
    assert observability_defs.failure_streak([]) == (0, None)


def test_failure_streak_past_the_lookback_has_no_start(monkeypatch):
    monkeypatch.setattr(observability_defs, "FAILURE_STREAK_LOOKBACK", 3)
    records = [_finished(f"r{i}", True) for i in range(3)]
    assert observability_defs.failure_streak(records) == (3, None)


def test_repeated_failure_alert_fires_from_the_second_failure_once_per_streak():
    run = SimpleNamespace(run_id="r3", job_name="idmc_gx")
    assert observability_defs.repeated_failure_alert(run, 1, "r3", "boom", DAY) is None
    second = observability_defs.repeated_failure_alert(run, 2, "r2", "boom", DAY)
    third = observability_defs.repeated_failure_alert(
        SimpleNamespace(run_id="r4", job_name="idmc_gx"), 3, "r2", "boom", DAY
    )
    assert second["fingerprint"] == third["fingerprint"] == _repeated_fp("idmc_gx", "r2")
    assert second["message"].startswith("Dagster job failing repeatedly: idmc_gx failed its last 2 runs")
    assert second["tags"]["failure_streak"] == "2"


def test_repeated_failure_alert_opens_a_new_issue_each_day_the_streak_goes_on():
    run = SimpleNamespace(run_id="r9", job_name="idmc_gx")
    today = observability_defs.repeated_failure_alert(run, 5, "r2", "boom", "2026-11-25")
    tomorrow = observability_defs.repeated_failure_alert(run, 6, "r2", "boom", "2026-11-26")
    assert today["fingerprint"] != tomorrow["fingerprint"]
    # Past the lookback the start is unknown: still one issue a day, not silence.
    long_a = observability_defs.repeated_failure_alert(run, 50, None, "boom", "2026-11-27")
    long_b = observability_defs.repeated_failure_alert(run, 50, None, "boom", "2026-11-27")
    assert long_a["fingerprint"] == long_b["fingerprint"] == _repeated_fp("idmc_gx", "long-streak", "2026-11-27")


def test_repeated_failure_alert_says_when_the_runs_only_logged_errors():
    run = SimpleNamespace(run_id="r3", job_name="darfur24_ingest")
    alert = observability_defs.repeated_failure_alert(run, 2, "r2", "429", DAY, failed=False)
    assert alert["message"] == "Dagster job failing repeatedly: darfur24_ingest logged errors on its last 2 runs — 429"


def test_failure_streak_counts_from_the_triggering_run_not_a_later_success():
    # r3 and r2 failed, then r4 succeeded before the daemon handled r3's failure.
    records = [_finished("r4", False), _finished("r3", True), _finished("r2", True), _finished("r1", False)]
    assert observability_defs.failure_streak(records, "r3") == (2, "r2")
    assert observability_defs.failure_streak(records) == (0, None)
    assert observability_defs.failure_streak(records, "unknown") == (0, None)


def test_long_streak_opens_at_most_two_issues_a_day(monkeypatch):
    monkeypatch.setattr(observability_defs, "FAILURE_STREAK_LOOKBACK", 3)
    run = SimpleNamespace(run_id="r2", job_name="idmc_gx")
    fingerprints = set()
    for n in range(1, 6):  # streak grows 1..5 with a lookback of 3
        records = [_finished(f"r{i}", True) for i in range(n, 0, -1)]
        streak, start = observability_defs.failure_streak(records, f"r{n}")
        alert = observability_defs.repeated_failure_alert(run, streak, start, "boom", DAY)
        if alert:
            fingerprints.add(tuple(alert["fingerprint"]))
    # Within one day: the issue of the known start, then one for the long streak.
    assert fingerprints == {tuple(_repeated_fp("idmc_gx", "r1")), tuple(_repeated_fp("idmc_gx", "long-streak"))}


def test_run_failure_sensor_alerts_on_a_streak_a_later_success_came_after(monkeypatch):
    sent = []
    monkeypatch.setattr(
        observability_defs, "capture_message", lambda msg, **kw: sent.append((msg, kw.get("level"), kw.get("fingerprint")))
    )
    run = SimpleNamespace(run_id="r3", job_name="idmc_gx")
    records = [_finished("r4", False), _finished("r3", True), _finished("r2", True), _finished("r1", False)]
    instance = SimpleNamespace(get_run_records=lambda **kw: records, all_logs=lambda run_id, of_type=None: [])
    context = SimpleNamespace(dagster_run=run, failure_event=SimpleNamespace(message="boom"), instance=instance)
    observability_defs.run_failure_glitchtip_sensor._run_status_sensor_fn(context)
    assert [level for _, level, _ in sent] == ["error", "fatal"]
    assert sent[1][2] == _repeated_fp("idmc_gx", "r2")


def test_run_failure_sensor_sends_the_repeated_alert_when_the_last_run_failed(monkeypatch):
    sent = []
    monkeypatch.setattr(
        observability_defs, "capture_message", lambda msg, **kw: sent.append((msg, kw.get("level"), kw.get("fingerprint")))
    )
    run = SimpleNamespace(run_id="r3", job_name="idmc_gx")
    records = [_finished("r3", True), _finished("r2", True), _finished("r1", False)]
    instance = SimpleNamespace(get_run_records=lambda **kw: records, all_logs=lambda run_id, of_type=None: [])
    context = SimpleNamespace(dagster_run=run, failure_event=SimpleNamespace(message="boom"), instance=instance)
    observability_defs.run_failure_glitchtip_sensor._run_status_sensor_fn(context)
    assert [level for _, level, _ in sent] == ["error", "fatal"]
    assert sent[1][2] == _repeated_fp("idmc_gx", "r2")


class _CapturingTransport(sentry_sdk.transport.Transport):
    def __init__(self, options=None):
        super().__init__(options)
        self.envelopes = []

    def capture_envelope(self, envelope):
        self.envelopes.append(envelope.serialize().decode())


class _Forbidden(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(403)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


def test_glitchtip_events_never_carry_the_idmc_client_id(monkeypatch):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Forbidden)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    transport = _CapturingTransport()
    real_init = sentry_sdk.init
    monkeypatch.setattr(sentry_sdk, "init", lambda **kw: real_init(transport=transport, **kw))
    monkeypatch.setattr(observability.settings, "sentry_dsn", "http://key@127.0.0.1:1/1")
    monkeypatch.setattr(observability, "_initialized", False)
    monkeypatch.setattr(idmc.settings, "idmc_client_id", "s3cret")
    monkeypatch.setattr(idmc, "IDU_URL", f"http://127.0.0.1:{server.server_address[1]}/idus/")
    try:
        observability.init_sentry()
        assert idmc._fetch_all() == []
        sentry_sdk.flush()
    finally:
        server.shutdown()
        real_init()  # detach the capturing client

    assert any("API request failed" in e for e in transport.envelopes)
    assert not any("s3cret" in e for e in transport.envelopes)


def test_init_sentry_turns_off_frame_local_variables(monkeypatch):
    captured = {}
    monkeypatch.setattr(sentry_sdk, "init", lambda **kw: captured.update(kw))
    monkeypatch.setattr(observability.settings, "sentry_dsn", "http://key@127.0.0.1:1/1")
    monkeypatch.setattr(observability, "_initialized", False)

    observability.init_sentry()

    assert captured["include_local_variables"] is False


def _raise_holding(hotline_message):
    raise RuntimeError("enrichment failed")


def test_glitchtip_events_never_carry_frame_local_variables(monkeypatch):
    transport = _CapturingTransport()
    real_init = sentry_sdk.init
    monkeypatch.setattr(sentry_sdk, "init", lambda **kw: real_init(transport=transport, **kw))
    monkeypatch.setattr(observability.settings, "sentry_dsn", "http://key@127.0.0.1:1/1")
    monkeypatch.setattr(observability, "_initialized", False)
    secret = uuid.uuid4().hex
    try:
        observability.init_sentry()
        try:
            _raise_holding(secret)
        except RuntimeError:
            sentry_sdk.capture_exception()
        sentry_sdk.flush()
    finally:
        real_init()

    assert any("enrichment failed" in e for e in transport.envelopes)
    assert any("_raise_holding" in e for e in transport.envelopes)
    assert not any(secret in e for e in transport.envelopes)
    assert not any('"vars"' in e for e in transport.envelopes)


def _check_event(asset, check, passed, severity=dg.AssetCheckSeverity.WARN):
    data = SimpleNamespace(asset_key=dg.AssetKey(asset), check_name=check, passed=passed, severity=severity)
    ev = SimpleNamespace(event_type=dg.DagsterEventType.ASSET_CHECK_EVALUATION, event_specific_data=data)
    return SimpleNamespace(dagster_event=ev)


def test_check_outcomes_extracts_gx_gates_and_skips_other_events():
    other = SimpleNamespace(dagster_event=SimpleNamespace(event_type=dg.DagsterEventType.STEP_SUCCESS))
    events = [_check_event(["acled", "bronze"], "bronze_shape", False, dg.AssetCheckSeverity.ERROR), other]
    out = observability_defs.check_outcomes(events + [SimpleNamespace(dagster_event=None)])
    assert out == [metrics.CheckOutcome("acled/bronze", "bronze_shape", False, "ERROR")]


def test_build_registry_exposes_run_and_gate_gauges():
    reg = metrics.build_registry("acled_job", False, 12.5, [metrics.CheckOutcome("a/b", "c", True, "WARN")])
    labels = {"job": "acled_job", "service": "clear-context-pipeline"}
    assert reg.get_sample_value("dagster_run_last_success", labels) == 0
    assert reg.get_sample_value("dagster_run_last_duration_seconds", labels) == 12.5
    gate = {**labels, "asset": "a/b", "check": "c", "severity": "WARN"}
    assert reg.get_sample_value("dagster_asset_check_last_passed", gate) == 1


def test_registry_uses_run_end_time_not_now():
    reg = metrics.build_registry("j", True, 1.0, [], finished_at=123.0)
    labels = {"job": "j", "service": "clear-context-pipeline"}
    assert reg.get_sample_value("dagster_run_last_timestamp_seconds", labels) == 123.0


def test_push_sends_job_and_registry_when_configured_and_nothing_when_not(monkeypatch):
    calls = []
    monkeypatch.setattr("prometheus_client.push_to_gateway", lambda *a, **k: calls.append((a, k)))
    monkeypatch.setattr(metrics.settings, "pushgateway_url", "")
    metrics.push_run_metrics("j", True, 1.0)
    assert calls == []
    monkeypatch.setattr(metrics.settings, "pushgateway_url", "http://pg:9091")
    metrics.push_run_metrics("j", False, 2.0, finished_at=5.0)
    (args, kwargs), = calls
    assert args == ("http://pg:9091",) and kwargs["job"] == "j"
    labels = {"job": "j", "service": "clear-context-pipeline"}
    assert kwargs["registry"].get_sample_value("dagster_run_last_success", labels) == 0


def test_push_failure_is_swallowed(monkeypatch):
    def boom(*a, **k):
        raise OSError("down")

    monkeypatch.setattr("prometheus_client.push_to_gateway", boom)
    monkeypatch.setattr(metrics.settings, "pushgateway_url", "http://pg:9091")
    metrics.push_run_metrics("j", True, 1.0)  # logged, not raised


def test_older_success_does_not_replace_newer_failure():
    newer = SimpleNamespace(dagster_run=SimpleNamespace(run_id="new"))
    assert not observability_defs.is_latest_finished([newer], "old")
    assert observability_defs.is_latest_finished([newer], "new")
    assert observability_defs.is_latest_finished([], "any")


def test_oldest_run_age_is_the_longest_in_progress_run_or_zero():
    records = [_record("a", started_min_ago=5), _record("b", started_min_ago=90), _record("c", starting_min_ago=1)]
    assert observability_defs.oldest_run_age_s(records, NOW) == 90 * 60
    assert observability_defs.oldest_run_age_s([], NOW) == 0.0


def test_heartbeat_registry_has_liveness_gauges():
    reg = metrics.build_heartbeat_registry(2, 600.0, now=99.0)
    labels = {"service": "clear-context-pipeline"}
    assert reg.get_sample_value("dagster_heartbeat_timestamp_seconds", labels) == 99.0
    assert reg.get_sample_value("dagster_running_runs", labels) == 2
    assert reg.get_sample_value("dagster_oldest_running_run_age_seconds", labels) == 600.0


def test_heartbeat_pushes_under_its_own_job(monkeypatch):
    calls = []
    monkeypatch.setattr("prometheus_client.push_to_gateway", lambda *a, **k: calls.append((a, k)))
    monkeypatch.setattr(metrics.settings, "pushgateway_url", "http://pg:9091")
    metrics.push_heartbeat(0, 0.0)
    (args, kwargs), = calls
    assert kwargs["job"] == "dagster_heartbeat"


def test_stuck_run_sensor_pushes_a_heartbeat_every_tick(monkeypatch):
    beats = []
    monkeypatch.setattr(observability_defs, "push_heartbeat", lambda running, age: beats.append((running, age)))
    instance = dg.DagsterInstance.ephemeral()
    ctx = dg.build_sensor_context(instance=instance)
    observability_defs.stuck_run_monitor_sensor(ctx)
    assert beats == [(0, 0.0)]  # idle: still reports, so a silent daemon is detectable


def test_dagster_log_lines_reach_glitchtip_with_the_job_step_fingerprint(monkeypatch):
    import json
    import logging

    transport = _CapturingTransport()
    real_init = sentry_sdk.init
    monkeypatch.setattr(sentry_sdk, "init", lambda **kw: real_init(transport=transport, **kw))
    monkeypatch.setattr(observability.settings, "sentry_dsn", "http://key@127.0.0.1:1/1")
    monkeypatch.setattr(observability, "_initialized", False)
    try:
        observability.init_sentry()
        logging.getLogger("dagster").error("iom_dtm_flash_alerts_gx - e209a4cf - silver failed", extra={"dagster_meta": _meta()})
        sentry_sdk.flush()
    finally:
        real_init()

    events = [json.loads(line) for env in transport.envelopes for line in env.splitlines() if '"fingerprint"' in line]
    assert events, transport.envelopes
    assert events[0]["fingerprint"][:2] == ["dagster-log|", "job=iom_dtm_flash_alerts_gx|"]
    assert events[0]["tags"]["run_id"] == "e209a4cf-7912-4877-b4e8-93b9e18cf29b"


def test_delayed_callback_on_a_cut_off_history_is_not_taken_for_a_new_streak(monkeypatch):
    # 100 failures in a row (r100 newest). The query returns only the 70 newest
    # (r100..r31). A delayed callback for r70 sees r70..r31, all failures, and the
    # history is cut off: the streak's start is unknown, so no new fingerprint.
    monkeypatch.setattr(observability_defs, "FAILURE_STREAK_LOOKBACK", 50)
    records = [_finished(f"r{i}", True) for i in range(100, 30, -1)]
    assert len(records) == 70
    assert observability_defs.failure_streak(records, "r70", 70) == (40, None)
    run = SimpleNamespace(run_id="r70", job_name="idmc_gx")
    # It joins that day's long-streak issue; it does not open one keyed on r31.
    late = observability_defs.repeated_failure_alert(run, 40, None, "boom", DAY)
    assert late["fingerprint"] == _repeated_fp("idmc_gx", "long-streak")


def test_a_short_history_is_not_cut_off():
    # Fewer rows than the query limit: the oldest run is the job's first, so the
    # streak's start is known.
    records = [_finished("r3", True), _finished("r2", True)]
    assert observability_defs.failure_streak(records, "r3", 70) == (2, "r2")


def test_a_streak_that_ends_inside_a_full_history_keeps_its_start():
    records = [_finished(f"r{i}", True) for i in range(70, 60, -1)] + [
        _finished(f"r{i}", False) for i in range(60, 0, -1)
    ]
    assert len(records) == 70
    assert observability_defs.failure_streak(records, "r70", 70) == (10, "r61")


def test_run_failure_sensor_files_a_delayed_callback_on_a_cut_off_history_under_its_own_day(monkeypatch):
    sent = []
    monkeypatch.setattr(
        observability_defs, "capture_message", lambda msg, **kw: sent.append((msg, kw.get("level"), kw.get("fingerprint")))
    )
    fetch = getattr(observability_defs, "FAILURE_STREAK_FETCH", observability_defs.FAILURE_STREAK_LOOKBACK + 20)
    # The job has failed far longer than the query reaches; r70 is handled late.
    records = [_finished(f"r{i}", True) for i in range(fetch + 30, 30, -1)][:fetch]
    run = SimpleNamespace(run_id="r70", job_name="idmc_gx")
    instance = SimpleNamespace(get_run_records=lambda **kw: records, all_logs=lambda run_id, of_type=None: [])
    context = SimpleNamespace(dagster_run=run, failure_event=SimpleNamespace(message="boom"), instance=instance)
    observability_defs.run_failure_glitchtip_sensor._run_status_sensor_fn(context)
    assert [level for _, level, _ in sent] == ["error", "fatal"]
    assert sent[1][2] == _repeated_fp("idmc_gx", "long-streak")


def test_a_job_that_logs_errors_but_never_fails_alerts_on_its_second_run(monkeypatch):
    # The darfur24 case: the connector catches the 429, logs it and returns
    # nothing, so every run succeeds. Real job, real instance, real event log.
    sent = []
    monkeypatch.setattr(
        observability_defs, "capture_message", lambda msg, **kw: sent.append((msg, kw.get("level"), kw.get("fingerprint")))
    )
    state = {"broken": True}

    @dg.op
    def fetch(context):
        if state["broken"]:
            context.log.error("[DARFUR24] feed request failed: 429 Too Many Requests")

    @dg.job
    def flaky_ingest():
        fetch()

    def handle(result):
        ctx = SimpleNamespace(dagster_run=result.dagster_run, instance=instance)
        observability_defs.run_logged_errors_glitchtip_sensor._run_status_sensor_fn(ctx)

    with dg.DagsterInstance.ephemeral() as instance:
        first = flaky_ingest.execute_in_process(instance=instance)
        handle(first)
        assert sent == []  # one bad run is not a streak
        assert instance.get_run_by_id(first.run_id).tags[observability_defs.LOGGED_ERRORS_TAG] == "1"

        second = flaky_ingest.execute_in_process(instance=instance)
        handle(second)
        assert len(sent) == 1
        message, level, fingerprint = sent[0]
        assert level == "fatal"
        assert message.startswith("Dagster job failing repeatedly: flaky_ingest logged errors on its last 2 runs")
        assert fingerprint[:4] == ["dagster-repeated-failure|", "flaky_ingest", "|", first.run_id]

        state["broken"] = False
        clean = flaky_ingest.execute_in_process(instance=instance)
        handle(clean)
        assert len(sent) == 1
        assert observability_defs.LOGGED_ERRORS_TAG not in instance.get_run_by_id(clean.run_id).tags

        # Broken again after a recovery: a new streak, so a new issue.
        state["broken"] = True
        handle(flaky_ingest.execute_in_process(instance=instance))
        fifth = flaky_ingest.execute_in_process(instance=instance)
        handle(fifth)
        assert len(sent) == 2
        assert sent[1][2][3] != first.run_id


def test_streak_head_is_the_newest_run_of_the_bad_block():
    records = [_finished("r5", False), _finished("r4", True), _finished("r3", False, logged_errors=True), _finished("r2", False)]
    assert observability_defs.streak_head(records, "r3") == "r4"
    assert observability_defs.streak_head(records, "r4") == "r4"
    assert observability_defs.streak_head(records, "r2") == "r2"  # a clean run is its own head
    assert observability_defs.streak_head(records, "gone") == "gone"


def test_a_failure_handled_before_the_earlier_logged_error_run_still_alerts(monkeypatch):
    # r1 succeeded with errors, r2 failed. The failure sensor handles r2 first:
    # r1 is not tagged yet, so it sees a streak of one and sends no repeated
    # alert. When the success sensor then tags r1, it must send it.
    sent = []
    monkeypatch.setattr(
        observability_defs, "capture_message", lambda msg, **kw: sent.append((msg, kw.get("level"), kw.get("fingerprint")))
    )
    r1 = _finished("r1", False)
    r2 = _finished("r2", True)
    records = [r2, r1, _finished("r0", False)]
    r1.dagster_run.job_name = r2.dagster_run.job_name = "darfur24_ingest"

    def add_run_tags(run_id, tags):
        r1.dagster_run.tags.update(tags)

    instance = SimpleNamespace(
        get_run_records=lambda **kw: records,
        all_logs=lambda run_id, of_type=None: [SimpleNamespace(dagster_event=None, level=40, user_message="429")],
        add_run_tags=add_run_tags,
    )
    failure_ctx = SimpleNamespace(dagster_run=r2.dagster_run, failure_event=SimpleNamespace(message="boom"), instance=instance)
    observability_defs.run_failure_glitchtip_sensor._run_status_sensor_fn(failure_ctx)
    assert [level for _, level, _ in sent] == ["error"]

    success_ctx = SimpleNamespace(dagster_run=r1.dagster_run, instance=instance)
    observability_defs.run_logged_errors_glitchtip_sensor._run_status_sensor_fn(success_ctx)
    assert [level for _, level, _ in sent] == ["error", "fatal"]
    assert sent[1][2] == _repeated_fp("darfur24_ingest", "r1")
    assert "last 2 runs" in sent[1][0]


def test_a_connector_module_logger_reaches_the_event_log_and_the_sensor(monkeypatch):
    # Connectors log with logging.getLogger("clear_pipeline.…"), not context.log.
    # Those lines enter the event log only through python_logs in dagster.yaml:
    # this test loads the baked deploy/dagster.yaml setting, so dropping it fails here.
    import logging
    import pathlib

    import yaml

    sent = []
    monkeypatch.setattr(
        observability_defs, "capture_message", lambda msg, **kw: sent.append((msg, kw.get("level"), kw.get("fingerprint")))
    )
    config = yaml.safe_load((pathlib.Path(__file__).parent.parent / "deploy" / "dagster.yaml").read_text())
    assert "clear_pipeline" in config["python_logs"]["managed_python_loggers"]
    module_logger = logging.getLogger("clear_pipeline.providers.darfur24")

    @dg.op
    def fetch():
        module_logger.error("[DARFUR24] feed request failed: 429 Too Many Requests")

    @dg.job
    def module_logger_ingest():
        fetch()

    with dg.instance_for_test(overrides={"python_logs": config["python_logs"]}) as instance:
        for _ in range(2):
            result = module_logger_ingest.execute_in_process(instance=instance)
            ctx = SimpleNamespace(dagster_run=result.dagster_run, instance=instance)
            observability_defs.run_logged_errors_glitchtip_sensor._run_status_sensor_fn(ctx)
    assert len(sent) == 1
    assert "module_logger_ingest logged errors on its last 2 runs" in sent[0][0]


def test_push_for_run_pushes_aggregated_llm_metrics(monkeypatch):
    import json

    from clear_pipeline.llm_telemetry import CALL_MARKER

    captured = {}
    monkeypatch.setattr(observability_defs, "push_run_metrics", lambda *a, **k: None)
    monkeypatch.setattr(
        observability_defs,
        "push_llm_metrics",
        lambda job, run_id, rows, finished_at=None: captured.update(
            job=job, run_id=run_id, rows=rows, finished_at=finished_at
        ),
    )

    def call(role, model, fallback, i, o, c, cost):
        return SimpleNamespace(
            dagster_event=None,
            level=20,
            user_message=CALL_MARKER + json.dumps({
                "role": role, "model_served": model, "fallback": fallback,
                "input_tokens": i, "output_tokens": o, "cache_read_tokens": c, "cost_usd": cost,
            }),
        )

    entries = [
        call("context", "m", False, 10, 2, 4, 0.001),
        call("context", "m", False, 5, 1, 0, 0.0005),
        SimpleNamespace(dagster_event=object(), level=20, user_message="STEP_FAILURE"),
    ]
    run = SimpleNamespace(run_id="r1", job_name="reliefweb_gx", status=dg.DagsterRunStatus.SUCCESS, tags={})
    record = SimpleNamespace(dagster_run=run, end_time=100.0, start_time=90.0)
    instance = SimpleNamespace(
        get_run_records=lambda **kw: [SimpleNamespace(dagster_run=run)],
        get_run_record_by_id=lambda rid: record,
        all_logs=lambda run_id, of_type=None: ([] if of_type is not None else entries),
    )
    context = SimpleNamespace(dagster_run=run, instance=instance)

    observability_defs.run_success_metrics_sensor._run_status_sensor_fn(context)

    assert captured["job"] == "reliefweb_gx"
    assert captured["finished_at"] == 100.0
    rows = captured["rows"]
    assert len(rows) == 1
    assert rows[0].calls == 2
    assert rows[0].input_tokens == 15
    assert rows[0].cache_read_tokens == 4
    assert abs(rows[0].cost_usd - 0.0015) < 1e-9


def test_push_for_run_exports_llm_metrics_even_for_a_non_latest_run(monkeypatch):
    pushed = {"llm": 0, "run": 0}
    monkeypatch.setattr(observability_defs, "push_run_metrics", lambda *a, **k: pushed.__setitem__("run", pushed["run"] + 1))
    monkeypatch.setattr(observability_defs, "push_llm_metrics", lambda *a, **k: pushed.__setitem__("llm", pushed["llm"] + 1))

    run = SimpleNamespace(run_id="older", job_name="reliefweb_gx", status=dg.DagsterRunStatus.SUCCESS, tags={})
    newer = SimpleNamespace(run_id="newer")
    record = SimpleNamespace(dagster_run=run, end_time=100.0, start_time=90.0)
    instance = SimpleNamespace(
        get_run_records=lambda **kw: [SimpleNamespace(dagster_run=newer)],
        get_run_record_by_id=lambda rid: record,
        all_logs=lambda run_id, of_type=None: [],
    )
    context = SimpleNamespace(dagster_run=run, instance=instance)

    observability_defs.run_success_metrics_sensor._run_status_sensor_fn(context)

    assert pushed["llm"] == 1
    assert pushed["run"] == 0
