"""Source scorecard v1 (#1615): is each data source arriving, and on time?

clear-api computes the numbers from the stored Signals (``sourceScorecard``:
volume, days with no Signal, freshness against the expected cadence, ingest
lag); this job reads them every hour and pushes them to the Pushgateway,
which Vector scrapes into OpenObserve for the dashboard (#1617). Auto-discovered
by load_from_defs_folder.

Unknown stays unknown: a null from clear-api is not pushed (no series),
never pushed as 0. ``clear_source_cadence_set`` says which sources have no
expected cadence. The relevance counts (#1617) use the pipeline's own grouping
threshold, ``settings.relevance_threshold``, pushed with them so the dashboard
names the threshold its share was read at. The push replaces the whole group,
so a source that leaves the list leaves the dashboard; and it fails the run
when it cannot be made.
"""

import time
from typing import Any

import dagster as dg

from clear_pipeline.defs.run_limits import max_runtime_tags
from clear_pipeline.providers import clear_api
from clear_pipeline.providers.metrics import push_or_raise
from clear_pipeline.signals.config import settings

JOB_NAME = "source_scorecard"
# The Pushgateway group. Not JOB_NAME: the run-metrics sensors push each run's
# status under its job name, and a push replaces the group it names.
PUSH_GROUP = "clear_source_scorecard"
STATUSES = ("NEVER_SEEN", "NO_CADENCE_SET", "NOT_MEASURED", "ON_SCHEDULE", "LATE")


def build_scorecard_registry(
    card: dict[str, Any], pushed_at: float | None = None, relevance_threshold: float | None = None
):
    """Gauges for one scorecard read. Split from the push so it is testable.

    Per source (label ``source``): registered, cadence set, cadence, status,
    Signals on the last measured day and over the range, measured days and
    days with no Signal, on-schedule days, freshness, ingest lag (median and
    p90), Signals published after they were collected, and the PROCESSED
    Signals that carry a relevance and those at or above the threshold
    (#1617). A None value has no series."""
    from prometheus_client import CollectorRegistry, Gauge

    reg = CollectorRegistry()
    base = {"service": settings.observability_service_name}
    labels = ["service", "source"]

    def gauge(name: str, doc: str, extra: list[str] | None = None) -> Gauge:
        return Gauge(name, doc, [*labels, *(extra or [])], registry=reg)

    registered = gauge("clear_source_registered", "1 if the source has a data_sources row")
    cadence_set = gauge("clear_source_cadence_set", "1 if the source has an expected cadence")
    cadence = gauge("clear_source_cadence_days", "Most days allowed between two deliveries")
    status = gauge("clear_source_status", "1 for the source's status on the last measured day", ["status"])
    last_day = gauge("clear_source_signals_last_day", "Ingested Signals received on the last measured UTC day")
    signals = gauge("clear_source_signals", "Ingested Signals received over the measured days")
    measured = gauge("clear_source_days_measured", "UTC days measured (ended) in the range")
    gaps = gauge("clear_source_days_without_signal", "Measured days with no ingested Signal")
    on_schedule = gauge("clear_source_on_schedule_days", "Measured days within the expected cadence")
    freshness = gauge("clear_source_freshness_seconds", "Seconds since the latest publishedAt")
    silence = gauge("clear_source_silence_seconds", "Seconds since the latest collectedAt in the range")
    lag = gauge("clear_source_ingest_lag_seconds", "collectedAt minus publishedAt over the range", ["quantile"])
    negative = gauge("clear_source_negative_lag_signals", "Signals published after they were collected")
    scored = gauge("clear_source_scored_signals", "PROCESSED Signals received over the measured days that carry a relevance")
    relevant = gauge("clear_source_relevant_signals", "Of the scored Signals, those at or above the relevance threshold")

    last_by_source: dict[str, int] = {}
    last_day_seen: dict[str, str] = {}
    for row in card.get("series") or []:
        if row["source"] not in last_day_seen or row["day"] > last_day_seen[row["source"]]:
            last_day_seen[row["source"]] = row["day"]
            last_by_source[row["source"]] = row["signals"]

    def put(g: Gauge, value: Any, **extra: str) -> None:
        if value is not None:
            g.labels(**base, source=src, **extra).set(value)

    for row in card["sources"]:
        src = row["source"]
        put(registered, int(bool(row["registered"])))
        put(cadence_set, int(row["cadenceDays"] is not None))
        put(cadence, row["cadenceDays"])
        for s in STATUSES:
            put(status, int(row["status"] == s), status=s)
        put(last_day, last_by_source.get(src))
        put(signals, row["signals"])
        put(measured, row["daysMeasured"])
        put(gaps, row["daysWithoutSignal"])
        put(on_schedule, row["onScheduleDays"])
        put(freshness, row["freshnessSeconds"])
        put(silence, row.get("silenceSeconds"))
        put(lag, row["ingestLagMedianSeconds"], quantile="0.5")
        put(lag, row["ingestLagP90Seconds"], quantile="0.9")
        put(negative, row["negativeLagSignals"])
        put(scored, row["scoredSignals"])
        put(relevant, row["relevantSignals"])

    if relevance_threshold is not None:
        Gauge(
            "clear_source_relevance_threshold",
            "The relevance a Signal must reach to count in clear_source_relevant_signals",
            ["service"],
            registry=reg,
        ).labels(**base).set(relevance_threshold)

    Gauge(
        "clear_source_scorecard_last_success_timestamp_seconds",
        "Unix time the scorecard was last pushed",
        ["service"],
        registry=reg,
    ).labels(**base).set(time.time() if pushed_at is None else pushed_at)
    return reg


@dg.op
def push_source_scorecard(context: dg.OpExecutionContext) -> None:
    """Read the scorecard from clear-api and replace the Pushgateway group."""
    threshold = settings.relevance_threshold
    card = clear_api.get_source_scorecard(threshold)
    push_or_raise(PUSH_GROUP, build_scorecard_registry(card, relevance_threshold=threshold))
    counts = {s: sum(1 for r in card["sources"] if r["status"] == s) for s in STATUSES}
    context.log.info("source scorecard pushed: %d sources, %s", len(card["sources"]), counts)


@dg.job(name=JOB_NAME, tags=max_runtime_tags(600))
def source_scorecard_job() -> None:
    push_source_scorecard()


# Hourly: freshness moves by the hour; the read is a few hundred ms on clear-api.
source_scorecard_schedule = dg.ScheduleDefinition(
    name="source_scorecard_schedule",
    job=source_scorecard_job,
    cron_schedule="7 * * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
