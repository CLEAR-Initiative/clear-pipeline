"""darfur24 feed fetch: a rate limit is a warning, other failures stay errors."""

import logging

import httpx

from clear_pipeline.providers import darfur24

URL = "https://darfur24.com/en/feed/"


def _respond(monkeypatch, status: int, body: str = "", headers: dict | None = None) -> list[dict]:
    calls: list[dict] = []

    def fake_get(url, **kwargs):
        calls.append(kwargs)
        return httpx.Response(status, text=body, headers=headers, request=httpx.Request("GET", url))

    monkeypatch.setattr(darfur24.httpx, "get", fake_get)
    return calls


def test_rate_limit_is_logged_as_a_warning(monkeypatch, caplog):
    # dev GlitchTip 4166: every 429 became an error and an alert, about half
    # the polls on 24–26 Nov 2026. The next poll picks up the missed items.
    _respond(monkeypatch, 429, headers={"retry-after": "120"})
    with caplog.at_level(logging.WARNING, logger=darfur24.logger.name):
        assert darfur24._fetch_feed(URL) is None
    records = [r for r in caplog.records if "DARFUR24" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.WARNING]
    assert "retry-after=120" in records[0].getMessage()


def test_other_http_failures_stay_errors(monkeypatch, caplog):
    _respond(monkeypatch, 403)
    with caplog.at_level(logging.WARNING, logger=darfur24.logger.name):
        assert darfur24._fetch_feed(URL) is None
    assert [r.levelno for r in caplog.records if "DARFUR24" in r.getMessage()] == [logging.ERROR]


def test_feed_is_fetched_with_a_named_user_agent(monkeypatch):
    calls = _respond(monkeypatch, 200, body="<rss/>")
    assert darfur24._fetch_feed(URL) == "<rss/>"
    assert calls[0]["headers"]["User-Agent"].startswith("CLEAR-feed-reader")
