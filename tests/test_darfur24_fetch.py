"""darfur24 feed fetch: polite to the site, and one alert per outage.

On 25–26 Nov 2026 the site answered 429 for 11 hours (GlitchTip prod issue
1180). Each failed poll logged an error and nothing said the feed was stale.
A throttled or timed-out fetch now logs a warning; one error is logged when
the feed has failed for `darfur24_stale_alert_hours`.
"""

import logging
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from clear_pipeline.providers import darfur24
from clear_pipeline.signals.config import settings

URL = "https://darfur24.com/en/feed/"


class FakeRedis:
    def __init__(self):
        self.data = {}

    def get(self, key):
        return self.data.get(key)

    def set(self, key, value, nx=False):
        if nx and key in self.data:
            return None
        self.data[key] = value
        return True

    def setex(self, key, ttl, value):
        self.data[key] = value
        self.data[f"ttl:{key}"] = ttl

    def exists(self, key):
        return int(key in self.data)

    def delete(self, *keys):
        for key in keys:
            self.data.pop(key, None)


@pytest.fixture
def redis(monkeypatch):
    fake = FakeRedis()
    monkeypatch.setattr(darfur24, "_redis", fake)
    return fake


def _respond(monkeypatch, status=200, text="<rss/>", headers=None, error=None):
    calls = []

    def fake_get(url, **kwargs):
        calls.append(kwargs)
        if error:
            raise error
        return httpx.Response(status, text=text, headers=headers, request=httpx.Request("GET", url))

    monkeypatch.setattr(darfur24.httpx, "get", fake_get)
    return calls


def test_fetch_names_clear_in_the_user_agent(redis, monkeypatch):
    calls = _respond(monkeypatch)
    assert darfur24._fetch_feed(URL) == "<rss/>"
    assert "CLEAR" in calls[0]["headers"]["User-Agent"]


def test_a_429_logs_a_warning_not_an_error(redis, monkeypatch, caplog):
    _respond(monkeypatch, status=429)
    with caplog.at_level(logging.WARNING):
        assert darfur24._fetch_feed(URL) is None
    assert [r.levelno for r in caplog.records] == [logging.WARNING]
    assert darfur24._failing_since_key(URL) in redis.data


def test_a_timeout_logs_a_warning_not_an_error(redis, monkeypatch, caplog):
    _respond(monkeypatch, error=httpx.ReadTimeout("The read operation timed out"))
    with caplog.at_level(logging.WARNING):
        assert darfur24._fetch_feed(URL) is None
    assert [r.levelno for r in caplog.records] == [logging.WARNING]


def test_a_404_is_an_error_at_once(redis, monkeypatch, caplog):
    _respond(monkeypatch, status=404)
    with caplog.at_level(logging.WARNING):
        assert darfur24._fetch_feed(URL) is None
    assert [r.levelno for r in caplog.records] == [logging.ERROR]
    assert darfur24._failing_since_key(URL) not in redis.data


def test_one_stale_error_per_outage_and_a_good_fetch_resets_it(redis, monkeypatch, caplog):
    long_ago = datetime.now(UTC) - timedelta(hours=settings.darfur24_stale_alert_hours + 1)
    redis.data[darfur24._failing_since_key(URL)] = long_ago.isoformat()
    _respond(monkeypatch, status=429)
    with caplog.at_level(logging.WARNING):
        darfur24._fetch_feed(URL)
        darfur24._fetch_feed(URL)
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "feed is stale" in errors[0].getMessage()

    _respond(monkeypatch)
    assert darfur24._fetch_feed(URL) == "<rss/>"
    assert darfur24._failing_since_key(URL) not in redis.data
    assert darfur24._stale_alerted_key(URL) not in redis.data


def test_retry_after_stops_the_next_fetch(redis, monkeypatch):
    _respond(monkeypatch, status=429, headers={"Retry-After": "900"})
    darfur24._fetch_feed(URL)
    assert redis.data["ttl:" + darfur24._backoff_key(URL)] == 900

    calls = _respond(monkeypatch)
    assert darfur24._fetch_feed(URL) is None
    assert calls == []


def test_retry_after_is_capped(redis, monkeypatch):
    _respond(monkeypatch, status=429, headers={"Retry-After": "999999"})
    darfur24._fetch_feed(URL)
    assert redis.data["ttl:" + darfur24._backoff_key(URL)] == darfur24._MAX_BACKOFF_SECONDS


def _long_ago():
    return (datetime.now(UTC) - timedelta(hours=settings.darfur24_stale_alert_hours + 1)).isoformat()


def test_the_stale_error_fires_while_waiting_for_retry_after(redis, monkeypatch, caplog):
    redis.data[darfur24._failing_since_key(URL)] = _long_ago()
    redis.data[darfur24._backoff_key(URL)] = "1"
    calls = _respond(monkeypatch)
    with caplog.at_level(logging.WARNING):
        assert darfur24._fetch_feed(URL) is None
        assert darfur24._fetch_feed(URL) is None
    assert calls == []
    assert [r.levelno for r in caplog.records] == [logging.ERROR]


def test_a_healthy_feed_does_not_hide_a_broken_one(redis, monkeypatch, caplog):
    other = "https://darfur24.com/feed/"
    redis.data[darfur24._failing_since_key(other)] = _long_ago()
    _respond(monkeypatch)
    assert darfur24._fetch_feed(URL) == "<rss/>"
    _respond(monkeypatch, status=500)
    with caplog.at_level(logging.ERROR):
        assert darfur24._fetch_feed(other) is None
    assert any("feed is stale" in r.getMessage() for r in caplog.records)


def test_an_empty_200_does_not_reset_the_outage(redis, monkeypatch, caplog):
    redis.data[darfur24._failing_since_key(URL)] = _long_ago()
    _respond(monkeypatch, text="  ")
    with caplog.at_level(logging.ERROR):
        assert darfur24._fetch_feed(URL) is None
    assert darfur24._failing_since_key(URL) in redis.data
    assert any("feed is stale" in r.getMessage() for r in caplog.records)
