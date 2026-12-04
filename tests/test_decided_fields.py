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


# ── Location ─────────────────────────────────────────────────────────────────

def test_a_kept_location_is_counted_and_returned():
    clear_api.reset_refused_writes()
    kept = {"updateSignalLocation": {"id": "s1", "generalLocation": {"id": "decided"}, "locationCorrectedAt": "2026-11-26T10:00:00Z"}}
    with patch.object(clear_api, "_execute", return_value=kept) as execute:
        assert clear_api.update_signal_location("s1", "loc")["generalLocation"] == {"id": "decided"}
    assert "locationCorrectedAt" in execute.call_args.args[0]
    assert clear_api.refused_writes_snapshot() == {"severity": 0, "location": 1}


def test_a_kept_severity_is_counted():
    clear_api.reset_refused_writes()
    kept = {"updateSignalSeverity": {"id": "s1", "severity": 5, "severityCorrectedAt": "2026-11-26T10:00:00Z"}}
    written = {"updateSignalSeverity": {"id": "s1", "severity": 2, "severityCorrectedAt": None}}
    with patch.object(clear_api, "_execute", side_effect=[kept, written]):
        update_signal_severity("s1", 2)
        update_signal_severity("s2", 2)
    assert clear_api.refused_writes_snapshot() == {"severity": 1, "location": 0}


def test_a_replay_move_on_an_older_clear_api_drops_the_run_inputs_and_the_marker(monkeypatch):
    monkeypatch.setattr(clear_api, "_run_inputs_supported", True)
    no_marker = clear_api.ClearApiError(
        'clear-api 400 (non-retryable): Cannot query field "locationCorrectedAt" on type "Signal".'
    )
    no_run = clear_api.ClearApiError(
        'clear-api 400 (non-retryable): Unknown argument "runKind" on field "Mutation.updateSignalLocation".'
    )
    moved = {"updateSignalLocation": {"id": "s1", "generalLocation": None}}
    with patch.object(clear_api, "_execute", side_effect=[no_marker, no_run, moved]) as execute:
        with clear_api.pipeline_run(clear_api.RUN_KIND_REPLAY, run_id="backfill-1"):
            assert clear_api.update_signal_location("s1", "loc") == moved["updateSignalLocation"]
    last_query, last_vars = execute.call_args.args
    assert "locationCorrectedAt" not in last_query and "runKind" not in last_query
    assert last_vars == {"id": "s1", "locationId": "loc"}


def test_the_drain_groups_on_a_kept_location():
    from clear_pipeline.defs.signals.connectors import LocatingSource
    from clear_pipeline.providers.location import PlacedBy, Placement

    class Locator(LocatingSource):
        def locate(self, view, *, plan=False):
            return Placement("model-loc", PlacedBy.AREA_CHOSEN)

    kept = {"id": "s1", "generalLocation": {"id": "decided", "name": "Decided"}, "locationCorrectedAt": "2026-11-26T10:00:00Z"}
    with (
        patch.object(stages, "update_signal_location", return_value=kept),
        patch.object(stages, "_record_geocode_misses", return_value=False),
    ):
        out = stages._locate_if_unplaced(Locator.__new__(Locator), VIEW, {"id": "s1"})
    assert out["generalLocation"] == {"id": "decided", "name": "Decided"}


def test_the_place_name_backfill_reports_a_kept_location():
    from clear_pipeline.backfill import place_names

    row = {"generalLocation": {"id": "cur"}}
    entry = {"signalId": "s1", "current": {"id": "cur"}, "proposed": {"kind": "location", "locationId": "new"}}
    with (
        patch.object(place_names, "get_signal_for_relocate", return_value=row),
        patch.object(place_names, "skip_reason", return_value=None),
        patch.object(place_names, "update_signal_location", return_value={"id": "s1", "locationCorrectedAt": "2026-11-26T10:00:00Z"}),
    ):
        assert place_names.apply_move(entry) == "kept_decided_location"
