"""A failed GDACS country must not let the poll watermark move past its window.

GDACS fans one poll out into one request per configured country. Before clear
#1683 a country that failed returned `[]`, which the ingest asset could not tell
from "no events here" — so the countries that did answer made the batch look
clean, the watermark advanced, and the unread window was never polled again.

Two halves, tested here:
  * `http_retry` retries a GDACS 400 (upstream load, measured 2026-11-27) while
    keeping the strict non-retryable-4xx rule for every other caller;
  * a half-successful poll still yields the good countries' events, but reports
    itself incomplete so the ingest asset holds the watermark.

Completion travels WITH the records, never through shared state: the poll sensor
deliberately lets a run start alongside a STARTED one, so an older run's result
could otherwise answer a newer run's question and the newer run would advance
past a window nobody read.

Deterministic: httpx and Redis are monkeypatched, no network, no sleeping.
"""

from contextlib import nullcontext
from datetime import UTC, datetime

import dagster as dg
import httpx
import pytest

from clear_pipeline.defs.signals import factory
from clear_pipeline.defs.signals.connectors import PollResult, as_poll_result
from clear_pipeline.providers import gdacs, http_retry


# ──────────────────────────────────────────────────────────────────────────────
# http_retry: the opt-in retryable status
# ──────────────────────────────────────────────────────────────────────────────
def _resp(status: int, body: str = "[]") -> httpx.Response:
    return httpx.Response(
        status_code=status,
        text=body,
        headers={"content-type": "application/json"},
        request=httpx.Request("GET", "https://example.test/x"),
    )


@pytest.fixture(autouse=True)
def _no_sleeping(monkeypatch):
    monkeypatch.setattr(http_retry.time, "sleep", lambda _s: None)


def test_opted_in_400_is_retried_until_it_succeeds(monkeypatch):
    calls: list[int] = []

    def fake_get(*_a, **_kw):
        calls.append(1)
        return _resp(400) if len(calls) == 1 else _resp(200, '[{"ok": true}]')

    monkeypatch.setattr(http_retry.httpx, "get", fake_get)
    resp = http_retry.get("https://example.test/x", retry_statuses=frozenset({400}))
    assert resp.status_code == 200
    assert len(calls) == 2, "the 400 should have been retried, not raised"


def test_opted_in_400_still_raises_once_the_retries_run_out(monkeypatch):
    calls: list[int] = []

    def fake_get(*_a, **_kw):
        calls.append(1)
        return _resp(400)

    monkeypatch.setattr(http_retry.httpx, "get", fake_get)
    with pytest.raises(httpx.HTTPStatusError):
        http_retry.get("https://example.test/x", retries=3, retry_statuses=frozenset({400}))
    assert len(calls) == 3


def test_a_400_is_still_a_caller_bug_for_everyone_else(monkeypatch):
    """The default must not change: HAPI/ACAPS/IOM DTM 4xx are our bugs, and
    retrying them five times would only slow the failure down."""
    calls: list[int] = []

    def fake_get(*_a, **_kw):
        calls.append(1)
        return _resp(400)

    monkeypatch.setattr(http_retry.httpx, "get", fake_get)
    with pytest.raises(httpx.HTTPStatusError):
        http_retry.get("https://example.test/x")
    assert len(calls) == 1, "a 400 with no opt-in must raise on the first attempt"


def test_gdacs_opts_the_400_in():
    assert 400 in gdacs._TRANSIENT_STATUSES


# ──────────────────────────────────────────────────────────────────────────────
# _fetch_for_country: a failed read is not an empty one
# ──────────────────────────────────────────────────────────────────────────────
@pytest.fixture
def gdacs_redis(fake_redis, monkeypatch):
    monkeypatch.setattr(gdacs, "_redis", fake_redis)
    return fake_redis


def _fetch(monkeypatch, *, raises=None, resp=None):
    def fake_get(*_a, **_kw):
        if raises is not None:
            raise raises
        return resp

    monkeypatch.setattr(gdacs.http_retry, "get", fake_get)
    return gdacs._fetch_for_country("Afghanistan", gdacs.datetime.now(gdacs.UTC), gdacs.datetime.now(gdacs.UTC))


def test_a_country_that_never_answered_is_not_ok(monkeypatch):
    events, ok = _fetch(
        monkeypatch,
        raises=httpx.HTTPStatusError(
            "400", request=httpx.Request("GET", "https://x.test"), response=_resp(400)
        ),
    )
    assert (events, ok) == ([], False)


def test_an_empty_body_is_a_clean_read_of_a_quiet_window(monkeypatch):
    """GDACS answers "no events" with 204 and no body. That window WAS read, so
    the watermark may move past it — the whole point of separating ok from []."""
    events, ok = _fetch(monkeypatch, resp=_resp(204, ""))
    assert (events, ok) == ([], True)


def test_an_html_error_page_is_not_a_clean_read(monkeypatch):
    html = httpx.Response(
        status_code=200,
        text="<html>GDACS Error</html>",
        headers={"content-type": "text/html"},
        request=httpx.Request("GET", "https://x.test"),
    )
    assert _fetch(monkeypatch, resp=html) == ([], False)


def test_events_come_back_ok(monkeypatch):
    body = '{"features": [{"a": 1}, {"b": 2}]}'
    events, ok = _fetch(monkeypatch, resp=_resp(200, body))
    assert ok is True
    assert len(events) == 2


# ──────────────────────────────────────────────────────────────────────────────
# fetch_gdacs_events: reporting a half-successful poll
# ──────────────────────────────────────────────────────────────────────────────
def _poll_with(monkeypatch, outcomes: dict[str, tuple[list[dict], bool]], since="now"):
    monkeypatch.setattr(gdacs.settings, "gdacs_countries", ",".join(outcomes))
    monkeypatch.setattr(
        gdacs, "_fetch_for_country", lambda country, _since, _now: outcomes[country]
    )
    monkeypatch.setattr(gdacs, "_parse_event", lambda raw: raw)
    arg = gdacs.datetime.now(gdacs.UTC) if since == "now" else since
    return gdacs.fetch_gdacs_events(since=arg)


def test_one_failed_country_is_reported_with_the_records(gdacs_redis, monkeypatch):
    events, unread, _window_start = _poll_with(
        monkeypatch,
        {
            "Sudan": ([{"gdacs_id": "s1"}], True),
            "Afghanistan": ([], False),
            "Venezuela": ([], True),
        },
    )
    # The country that answered is still ingested this run — the failure costs a
    # held watermark, not the other countries' events.
    assert [e["gdacs_id"] for e in events] == ["s1"]
    assert unread == ["Afghanistan"]


def test_an_all_clear_poll_reports_nothing_unread(gdacs_redis, monkeypatch):
    events, unread, _window_start = _poll_with(
        monkeypatch, {"Sudan": ([], True), "Afghanistan": ([{"gdacs_id": "a1"}], True)}
    )
    assert [e["gdacs_id"] for e in events] == ["a1"]
    assert unread == []


def test_completion_is_not_stored_anywhere(gdacs_redis, monkeypatch):
    """The regression guard for the race: gdacs_ingest runs may overlap, so an
    incomplete poll must leave NO trace that a concurrent run could read (or
    clear). Only the seen-set and the watermark belong in Redis."""
    _poll_with(monkeypatch, {"Sudan": ([], False)})
    assert [k for k in gdacs_redis.store if "incomplete" in k or "complete" in k] == []


def test_a_poll_with_no_watermark_reports_the_window_it_used(gdacs_redis, monkeypatch):
    """P1: without this the retry recomputes `now - lookback` and the floor
    slides forward, dropping the oldest slice of the backfill window."""
    before = gdacs.datetime.now(gdacs.UTC)
    _events, _unread, window_start = _poll_with(
        monkeypatch, {"Sudan": ([], False)}, since=None
    )
    expected = before - gdacs.timedelta(days=gdacs.settings.initial_lookback_days)
    assert abs((window_start - expected).total_seconds()) < 5


def test_a_poll_with_a_watermark_reports_it_unchanged(gdacs_redis, monkeypatch):
    ts = gdacs.datetime(2026, 11, 20, 8, 0, tzinfo=gdacs.UTC)
    _events, _unread, window_start = _poll_with(
        monkeypatch, {"Sudan": ([], True)}, since=ts
    )
    assert window_start == ts


# ──────────────────────────────────────────────────────────────────────────────
# The ingest asset: the watermark waits for an incomplete poll
# ──────────────────────────────────────────────────────────────────────────────
class _FakeConnector:
    """Minimal PollSource. `complete=None` returns a bare list from `poll`, i.e.
    every connector that doesn't fan out and so can't half-succeed."""

    source = "faketip"
    polled = True
    drained = True
    poll_interval_minutes = 30

    def __init__(self, records, complete=None, *, watermark=None, window_start=None):
        self._records = records
        self._complete = complete
        self._watermark = watermark
        self._window_start = window_start
        self.watermarks: list = []
        self.polled_since: list = []

    def poll(self, since):
        self.polled_since.append(since)
        if self._complete is None:
            return self._records
        return PollResult(
            records=self._records,
            complete=self._complete,
            detail="countries not read: Afghanistan",
            window_start=self._window_start,
        )

    def external_id(self, record):
        return record["id"]

    def published_at(self, record):
        return "2026-11-27T00:00:00Z"

    def raw_bytes(self, record):
        return b"{}"

    def api_source_id(self):
        return "ds-fake"

    def to_signal_input(self, record, api_source_id):
        return {"externalId": record["id"], "sourceId": api_source_id}

    def last_synced(self):
        return self._watermark

    def set_watermark(self, ts):
        self.watermarks.append(ts)

    def post_create(self, record):
        pass

    def to_content_update_input(self, input_data, created):
        return None


def _materialize(connector, monkeypatch):
    monkeypatch.setattr(factory.lake, "s3_client", lambda: object())
    monkeypatch.setattr(factory.lake, "write_raw", lambda *_a, **_kw: None)
    monkeypatch.setattr(factory, "create_signal", lambda _i: {"id": "sig-1"})
    monkeypatch.setattr(factory, "dagster_run_id", lambda _c: "run-1")
    monkeypatch.setattr(factory, "pipeline_run", lambda **_kw: nullcontext())
    asset = factory.build_source_assets(connector)[0]
    return asset(dg.build_asset_context())


def test_an_incomplete_poll_holds_the_watermark_but_still_creates_signals(monkeypatch):
    conn = _FakeConnector([{"id": "r1"}], complete=False)
    result = _materialize(conn, monkeypatch)
    assert result.metadata["signals_created"] == 1, "the good countries still land"
    assert result.metadata["poll_complete"] is False
    assert conn.watermarks == [], "the unread window must be polled again"


def test_a_complete_poll_advances_the_watermark(monkeypatch):
    conn = _FakeConnector([{"id": "r1"}], complete=True)
    result = _materialize(conn, monkeypatch)
    assert result.metadata["signals_created"] == 1
    assert len(conn.watermarks) == 1


def test_a_connector_returning_a_bare_list_is_complete_by_definition(monkeypatch):
    """A single-request poll either returns records or raises, so the ~10 other
    connectors keep their behaviour without changing anything."""
    conn = _FakeConnector([{"id": "r1"}])
    assert as_poll_result([{"id": "r1"}]).complete is True
    _materialize(conn, monkeypatch)
    assert len(conn.watermarks) == 1


def test_an_empty_incomplete_poll_reports_itself(monkeypatch):
    """Every country failing means no records at all — the early return must
    still say the poll was incomplete rather than looking like a quiet window."""
    conn = _FakeConnector([], complete=False)
    result = _materialize(conn, monkeypatch)
    assert result.metadata["signals_created"] == 0
    assert result.metadata["poll_complete"] is False
    assert conn.watermarks == []


def test_an_incomplete_first_poll_pins_the_backfill_floor(monkeypatch):
    """P1: with no watermark yet, an incomplete poll must pin the lower bound it
    used. Otherwise the next attempt recomputes `now - lookback`, the floor
    slides forward by one poll interval, and the oldest slice is never fetched."""
    floor = datetime(2026, 11, 20, 8, 0, tzinfo=UTC)
    conn = _FakeConnector([], complete=False, watermark=None, window_start=floor)
    _materialize(conn, monkeypatch)
    assert conn.watermarks == [floor], "the floor must be pinned, not left to drift"


def test_an_incomplete_poll_with_a_watermark_pins_nothing(monkeypatch):
    """The watermark already is the floor, so writing it again would be noise —
    and an advance would be the very bug this guards against."""
    ts = datetime(2026, 11, 26, 5, 27, tzinfo=UTC)
    conn = _FakeConnector([], complete=False, watermark=ts, window_start=ts)
    _materialize(conn, monkeypatch)
    assert conn.watermarks == []


def test_a_complete_first_poll_advances_past_the_floor(monkeypatch):
    """The pin is for failures only: a clean first poll still moves to
    poll_started, so the backfill window isn't re-read every tick."""
    floor = datetime(2026, 11, 20, 8, 0, tzinfo=UTC)
    conn = _FakeConnector([{"id": "r1"}], complete=True, watermark=None, window_start=floor)
    _materialize(conn, monkeypatch)
    assert len(conn.watermarks) == 1 and conn.watermarks[0] > floor
