"""Clearing an event's onset when the stored one is implausible.

`earliest_onset_iso` now rejects a date outside the plausibility window, which
stops new bad onsets being written — but an event written before that still
carries one, and the guarded write skipped a None, so the rejected date stayed.

That is not untidy data any more. clear-api's alert gate reads `startedAt` and
suppresses an event whose onset is older than the bound, so a recent event with
an invented 424-day onset would never alert at all. A null onset falls back to
signal recency, which is the honest answer when the onset is unknown
(clear #1732).
"""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from clear_pipeline.providers import event as ev


def _iso(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


@pytest.fixture
def grouping(monkeypatch):
    """Attach a signal to one matching active event, with everything past the
    attach stubbed. The event's stored onset and the text-extracted onset are
    both settable, and the recorded `update_event` payloads come back."""
    now = datetime.now(UTC)
    calls: list[tuple[str, dict]] = []

    state = SimpleNamespace(stored_onset=None, extracted=None)
    target = {"id": "evt-1", "lastSignalCreatedAt": _iso(now), "types": ["FL"]}

    monkeypatch.setattr(ev, "_get_active_events", lambda: [target])
    monkeypatch.setattr(ev, "_open_by_event_date", lambda events: events)
    monkeypatch.setattr(ev, "_event_matches", lambda e, a, l: True)
    monkeypatch.setattr(ev, "update_event", lambda eid, data: calls.append((eid, data)) or target)
    monkeypatch.setattr(ev, "_rewrite_event", lambda *a: (None, []))
    monkeypatch.setattr(ev, "_compute_event_severity", lambda *a: None)
    monkeypatch.setattr(ev, "_resolve_population_displaced", lambda **k: None)
    monkeypatch.setattr(ev, "_merge_event_stats", lambda *a: {})
    monkeypatch.setattr(ev, "_invalidate_events_cache", lambda: None)
    monkeypatch.setattr(
        ev, "extract_event_start_from_text", lambda *a, **k: state.extracted
    )

    def run(*, stored_onset: str | None, extracted: str | None = None) -> dict:
        state.extracted = extracted
        target.pop("startedAt", None)
        if stored_onset is not None:
            target["startedAt"] = stored_onset
        calls.clear()
        ev._match_and_act(
            signal_id="sig-1",
            signal_title="Flooding in the district",
            signal_description=None,
            classification=SimpleNamespace(summary="Flooding"),
            admin2_id="admin2-1",
            level_2="flood",
            glide_code="FL",
            ts=_iso(now),
            location_name="Somewhere",
            primary=None,
            resolved_stats={"casualties": None, "population_affected": None},
        )
        # The first call attaches the signal; the onset write is the second.
        return calls[-1][1] if calls else {}

    return SimpleNamespace(run=run, now=now)


def test_clears_an_implausible_stored_onset(grouping):
    # The Al Buram shape: a recent event carrying an onset from 424 days back,
    # with nothing plausible to replace it.
    ancient = _iso(grouping.now - timedelta(days=424))

    payload = grouping.run(stored_onset=ancient)

    assert payload["startedAt"] is None


def test_leaves_a_plausible_stored_onset_untouched(grouping):
    recent = _iso(grouping.now - timedelta(days=3))

    payload = grouping.run(stored_onset=recent)

    # Nothing to change: no write for the field at all, rather than a rewrite
    # of the same value.
    assert "startedAt" not in payload


def test_writes_nothing_when_there_was_never_an_onset(grouping):
    # Null stays null; the clear is for a REJECTED date, not for absence.
    payload = grouping.run(stored_onset=None)

    assert "startedAt" not in payload


def test_prefers_a_plausible_replacement_over_clearing(grouping):
    # An implausible stored onset AND a usable one from the text: take the
    # text's rather than clearing.
    ancient = _iso(grouping.now - timedelta(days=424))
    fresh = (grouping.now - timedelta(days=2)).date().isoformat()

    payload = grouping.run(stored_onset=ancient, extracted=fresh)

    assert payload["startedAt"] == fresh


def test_clears_when_the_replacement_is_also_implausible(grouping):
    ancient = _iso(grouping.now - timedelta(days=424))
    also_ancient = (grouping.now - timedelta(days=300)).date().isoformat()

    payload = grouping.run(stored_onset=ancient, extracted=also_ancient)

    assert payload["startedAt"] is None
