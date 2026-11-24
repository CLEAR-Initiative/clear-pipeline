"""Unit tests for the Nominatim geocoder's Redis cache.

The geocode result cache moved from clear-api Postgres to the pipeline's own
Redis (C-1445 slice-4 follow-up) — the same store the rate-limiter and circuit
breaker already use — so the geoparser owns its caching end-to-end with no
clear-api round-trip. These cover the lookup/write round-trip, the status-based
TTLs, and negative-result caching, with a FakeRedis and a stubbed HTTP layer so
nothing touches the network.
"""

import json

import pytest

from clear_pipeline.providers import nominatim


class _Resp:
    """Minimal httpx.Response stand-in."""

    def __init__(self, status_code: int, payload):
        self.status_code = status_code
        self._payload = payload
        self.text = payload if isinstance(payload, str) else json.dumps(payload)

    def json(self):
        return self._payload


@pytest.fixture
def geocoder_on(monkeypatch, fake_redis):
    """Enable the geocoder (API key set) and back it with a FakeRedis."""
    monkeypatch.setattr(nominatim, "_redis", fake_redis)
    monkeypatch.setattr(nominatim.settings, "locationiq_api_key", "test-key")
    return fake_redis


def _cache_keys(fake_redis) -> list[str]:
    return [k for k in fake_redis.store if k.startswith(nominatim._CACHE_KEY_PREFIX)]


def test_search_result_is_cached_then_served_from_redis(geocoder_on, monkeypatch):
    results = [{"lat": "14.0", "lon": "33.4", "display_name": "Gezira", "importance": 0.4}]
    calls = {"n": 0}

    def fake_get(_url, **_kwargs):
        calls["n"] += 1
        return _Resp(200, results)

    monkeypatch.setattr(nominatim.httpx, "get", fake_get)

    assert nominatim.search("Gezira", country_codes="sd") == results
    assert calls["n"] == 1
    # Second identical call is served from Redis — no second upstream hit.
    assert nominatim.search("Gezira", country_codes="sd") == results
    assert calls["n"] == 1
    # Written under the OK TTL.
    (key,) = _cache_keys(geocoder_on)
    assert geocoder_on.ttls[key] == nominatim.settings.geocoder_cache_ttl_ok_seconds


def test_empty_result_is_cached_as_no_result(geocoder_on, monkeypatch):
    calls = {"n": 0}

    def fake_get(_url, **_kwargs):
        calls["n"] += 1
        return _Resp(200, [])

    monkeypatch.setattr(nominatim.httpx, "get", fake_get)

    assert nominatim.search("Nowhere", country_codes="sd") is None
    # Cached negative short-circuits the second call.
    assert nominatim.search("Nowhere", country_codes="sd") is None
    assert calls["n"] == 1
    (key,) = _cache_keys(geocoder_on)
    assert geocoder_on.ttls[key] == nominatim.settings.geocoder_cache_ttl_no_result_seconds


def test_reverse_result_is_cached(geocoder_on, monkeypatch):
    payload = {"display_name": "Gezira, Sudan", "address": {"state": "Al Jazirah"}}
    calls = {"n": 0}

    def fake_get(_url, **_kwargs):
        calls["n"] += 1
        return _Resp(200, payload)

    monkeypatch.setattr(nominatim.httpx, "get", fake_get)

    assert nominatim.reverse(14.0, 33.4) == payload
    assert nominatim.reverse(14.0, 33.4) == payload
    assert calls["n"] == 1


def test_cached_payload_shape_is_status_plus_response(geocoder_on, monkeypatch):
    results = [{"lat": "1", "lon": "2", "display_name": "X"}]
    monkeypatch.setattr(nominatim.httpx, "get", lambda _u, **_k: _Resp(200, results))
    nominatim.search("X", country_codes="sd")
    (key,) = _cache_keys(geocoder_on)
    stored = json.loads(geocoder_on.store[key])
    assert stored["status"] == "ok"
    assert stored["responseJson"] == results
    assert stored["endpoint"] == "search"


def test_disabled_geocoder_never_touches_cache(monkeypatch, fake_redis):
    # No API key → search returns None immediately: no Redis, no HTTP.
    monkeypatch.setattr(nominatim, "_redis", fake_redis)
    monkeypatch.setattr(nominatim.settings, "locationiq_api_key", "")
    monkeypatch.setattr(
        nominatim.httpx, "get",
        lambda *_a, **_k: pytest.fail("geocoder disabled — must not hit upstream"),
    )
    assert nominatim.search("Gezira") is None
    assert _cache_keys(fake_redis) == []
