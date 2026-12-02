"""Dataminr must not mark an alert seen until it has actually persisted.

Both fetch paths used to write ``dataminr:seen:<alertId>`` while fetching,
before ``createSignal`` had run. That voided the ingest factory's retry
guarantee: the factory holds the watermark when a record fails, but the
re-poll skipped the record as already seen, and the first poll that then
succeeded advanced the watermark past it — losing it for good. A transient S3
outage on 2026-12-02 dropped two prod alerts exactly this way (clear #1821).

The seen-set is now READ during the fetch and WRITTEN only by ``mark_seen()``,
which the connector calls from ``post_create``. A per-poll set keeps the
within-poll guarantee the Redis write used to provide.
"""

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from clear_pipeline.providers import dataminr

SINCE = datetime(2026, 1, 1, tzinfo=UTC)
EVENT_TIME_MS = int(datetime(2026, 6, 1, tzinfo=UTC).timestamp() * 1000)


class FakeRedis:
    """Only the operations the fetch paths and mark_seen use."""

    def __init__(self) -> None:
        self.store: dict[str, str] = {}

    def exists(self, key: str) -> int:
        return 1 if key in self.store else 0

    def setex(self, key: str, _ttl: int, value: str) -> None:
        self.store[key] = value

    def get(self, key: str) -> str | None:
        return self.store.get(key)

    def set(self, key: str, value: str) -> None:
        self.store[key] = value

    def delete(self, *keys: str) -> int:
        return sum(1 for k in keys if self.store.pop(k, None) is not None)


class FakeResponse:
    def __init__(self, payload: dict) -> None:
        self._payload = payload
        self.status_code = 200

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict:
        return self._payload


def _alert(alert_id: str) -> dict:
    return {
        "alertId": alert_id,
        "eventTime": EVENT_TIME_MS,
        "headline": f"headline for {alert_id}",
    }


def _serve(*pages: dict):
    """A ``_request_with_rate_limit`` stand-in that walks ``pages`` once per poll,
    restarting whenever a poll begins (no ``from`` cursor)."""
    state = {"i": 0}

    def _request(_method, _url, _token, *, auth_scheme=None, params=None):  # noqa: ANN001
        if not (params or {}).get("from"):
            state["i"] = 0
        page = pages[min(state["i"], len(pages) - 1)]
        state["i"] += 1
        return FakeResponse(page)

    return _request


@pytest.fixture
def redis_(monkeypatch) -> FakeRedis:
    fake = FakeRedis()
    monkeypatch.setattr(dataminr, "_redis", fake)
    monkeypatch.setattr(dataminr, "_get_legacy_token", lambda: "token")
    return fake


def test_fetch_leaves_the_seen_set_untouched(redis_, monkeypatch):
    monkeypatch.setattr(
        dataminr, "_request_with_rate_limit", _serve({"alerts": [_alert("A")], "to": None})
    )

    fetched = dataminr._fetch_signals_legacy(SINCE)

    assert [s.alertId for s in fetched] == ["A"]
    # The whole point of the fix: nothing was written, so a record that fails to
    # persist is still eligible for the next poll.
    assert redis_.store == {}


def test_an_alert_that_never_persisted_is_fetched_again(redis_, monkeypatch):
    monkeypatch.setattr(
        dataminr, "_request_with_rate_limit", _serve({"alerts": [_alert("A")], "to": None})
    )

    first = dataminr._fetch_signals_legacy(SINCE)
    # post_create never ran — this is the failed-record case the factory retries.
    second = dataminr._fetch_signals_legacy(SINCE)

    assert [s.alertId for s in first] == ["A"]
    assert [s.alertId for s in second] == ["A"]


def test_once_marked_seen_the_next_poll_skips_it(redis_, monkeypatch):
    monkeypatch.setattr(
        dataminr, "_request_with_rate_limit", _serve({"alerts": [_alert("A")], "to": None})
    )

    assert [s.alertId for s in dataminr._fetch_signals_legacy(SINCE)] == ["A"]
    dataminr.mark_seen("A")
    assert redis_.store == {"dataminr:seen:A": "1"}

    assert dataminr._fetch_signals_legacy(SINCE) == []


def test_the_same_alert_on_two_pages_is_fetched_once(redis_, monkeypatch):
    # Within-poll dedup: the Redis write used to provide this, so dropping it
    # without the per-poll set would have double-ingested a repeated alert.
    monkeypatch.setattr(
        dataminr,
        "_request_with_rate_limit",
        _serve(
            {"alerts": [_alert("A"), _alert("B")], "to": "cursor-1"},
            {"alerts": [_alert("A")], "to": None},
        ),
    )

    fetched = dataminr._fetch_signals_legacy(SINCE)

    assert [s.alertId for s in fetched] == ["A", "B"]


def test_mark_seen_is_the_only_writer_and_the_connector_calls_it(monkeypatch):
    from clear_pipeline.defs.signals.connectors import DataminrConnector

    marked: list[str] = []
    monkeypatch.setattr(dataminr, "mark_seen", lambda alert_id: marked.append(alert_id))

    DataminrConnector().post_create(SimpleNamespace(alertId="A"))

    assert marked == ["A"]
