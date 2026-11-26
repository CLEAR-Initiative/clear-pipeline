"""Decided fields (clear-api ADR-0024): a person can decide a Signal's severity
or location, and clear-api then keeps it against a pipeline write. The call
succeeds and returns the kept value with ``severityCorrectedAt`` /
``locationCorrectedAt`` set. The drain uses the kept value, does not retry,
and an older clear-api without the markers keeps working."""

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from clear_pipeline.defs.signals import stages
from clear_pipeline.defs.signals.connectors import SignalView
from clear_pipeline.providers import clear_api
from clear_pipeline.providers.clear_api import update_signal_severity
from clear_pipeline.signals.config import settings


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(clear_api, "_decided_markers_supported", True)


class _Response:
    def __init__(self, status_code: int, body: dict):
        self.status_code = status_code
        self._body = body
        self.text = str(body)

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


def test_the_severity_write_asks_for_the_marker():
    kept = {"updateSignalSeverity": {"id": "s1", "severity": 5, "severityCorrectedAt": "2026-11-26T10:00:00Z"}}
    with patch.object(clear_api, "_execute", return_value=kept) as execute:
        assert update_signal_severity("s1", 2) == kept["updateSignalSeverity"]
    assert "severityCorrectedAt" in execute.call_args.args[0]


def test_an_older_clear_api_gets_the_write_without_the_marker_from_then_on(monkeypatch):
    monkeypatch.setenv("CLEAR_API_URL", "http://clear-api.test/graphql")
    monkeypatch.setenv("CLEAR_API_KEY", "key")
    sent: list[str] = []
    refusal = _Response(400, {"errors": [{
        "message": 'Cannot query field "severityCorrectedAt" on type "Signal".',
        "extensions": {"code": "GRAPHQL_VALIDATION_FAILED"},
    }]})

    def post(_url, json, **_kwargs):
        sent.append(json["query"])
        if "severityCorrectedAt" in json["query"]:
            return refusal
        return _Response(200, {"data": {"updateSignalSeverity": {"id": "s1", "severity": 2}}})

    with patch.object(clear_api.httpx, "post", side_effect=post):
        assert update_signal_severity("s1", 2) == {"id": "s1", "severity": 2}
        assert update_signal_severity("s1", 3) == {"id": "s1", "severity": 2}
    assert ["severityCorrectedAt" in q for q in sent] == [True, False, False]
    assert clear_api._decided_markers_supported is False


def test_another_validation_error_is_not_a_reason_to_drop_the_marker():
    other = clear_api.ClearApiError('clear-api 400 (non-retryable): Cannot query field "nope" on type "Signal".')
    with patch.object(clear_api, "_execute", side_effect=other):
        with pytest.raises(clear_api.ClearApiError):
            update_signal_severity("s1", 2)
    assert clear_api._decided_markers_supported is True


# ── The drain stage ──────────────────────────────────────────────────────────

VIEW = SignalView(external_id="x:1", title="Shelling in the market", timestamp="2026-11-26T09:00:00Z")


def _created() -> dict:
    return {"id": "s1", "severity": None, "source": {"name": settings.sudan_war_x_source_name}}


def test_the_drain_groups_with_a_kept_severity_and_does_not_retry():
    kept = {"id": "s1", "severity": 5, "severityCorrectedAt": "2026-11-26T10:00:00Z"}
    with (
        patch.object(stages, "extract_event", return_value=SimpleNamespace(severity=2)),
        patch.object(stages, "update_signal_severity", return_value=kept) as write,
    ):
        out = stages._apply_llm_severity_at_drain(VIEW, _created())
    assert out["severity"] == 5
    write.assert_called_once_with("s1", 2)


def test_the_drain_uses_its_own_severity_when_nobody_decided_one():
    written = {"id": "s1", "severity": 2, "severityCorrectedAt": None}
    with (
        patch.object(stages, "extract_event", return_value=SimpleNamespace(severity=2)),
        patch.object(stages, "update_signal_severity", return_value=written) as write,
    ):
        out = stages._apply_llm_severity_at_drain(VIEW, _created())
    assert out["severity"] == 2
    write.assert_called_once()


def test_a_failed_write_is_still_retried():
    written = {"id": "s1", "severity": 2, "severityCorrectedAt": None}
    with (
        patch.object(stages, "extract_event", return_value=SimpleNamespace(severity=2)),
        patch.object(stages, "update_signal_severity", side_effect=[RuntimeError("blip"), written]) as write,
    ):
        out = stages._apply_llm_severity_at_drain(VIEW, _created())
    assert out["severity"] == 2
    assert write.call_count == 2
