from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from clear_pipeline.providers import event as ev
from clear_pipeline.providers.classify import SignalClassification


def _iso(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


@pytest.fixture
def grouping(monkeypatch):
    now = datetime.now(UTC)
    calls: list[tuple[str, dict]] = []
    state = SimpleNamespace(active=[], members=[], rewrite=None)

    monkeypatch.setattr(ev, "_get_active_events", lambda: state.active)
    monkeypatch.setattr(ev, "_open_by_event_date", lambda events: events)
    monkeypatch.setattr(ev, "_event_matches", lambda e, a, l: True)
    monkeypatch.setattr(ev, "create_event", lambda data: {"id": "evt-new", **data})
    monkeypatch.setattr(ev, "update_event", lambda eid, data: calls.append((eid, data)) or {"id": eid})
    monkeypatch.setattr(ev, "_rewrite_event", lambda *a, **k: (state.rewrite, state.members))
    monkeypatch.setattr(ev, "_set_event_figures", lambda *a, **k: None)
    monkeypatch.setattr(ev, "_rewrite_fields", lambda *a, **k: {})
    monkeypatch.setattr(ev, "_invalidate_events_cache", lambda: None)
    monkeypatch.setattr(ev, "extract_event_start_from_text", lambda *a, **k: None)

    def run(*, members: list[dict], target: dict | None = None, llm_start: str | None = None) -> dict:
        state.members = members
        state.rewrite = SimpleNamespace(start_date=llm_start) if llm_start else None
        state.active = [target] if target else []
        calls.clear()
        ev._match_and_act(
            signal_id="sig-1",
            signal_title="Incident in the district",
            signal_description=None,
            classification=SignalClassification(
                disaster_types=["OT"], relevance=0.9, severity=3, summary="Incident"
            ),
            admin2_id="admin2-1",
            level_2="other",
            glide_code="OT",
            ts=_iso(now),
            location_name="Somewhere",
            primary=None,
        )
        return calls[-1][1] if calls else {}

    return SimpleNamespace(run=run, now=now)


def _member(start: datetime | None, accuracy: str | None = "DAY") -> dict:
    return {
        "id": "sig-1",
        "startDate": _iso(start) if start else None,
        "startDateAccuracy": accuracy if start else None,
    }


def _target(now: datetime, started_at: str | None = None) -> dict:
    target = {"id": "evt-1", "lastSignalCreatedAt": _iso(now), "types": ["OT"]}
    if started_at is not None:
        target["startedAt"] = started_at
    return target


def test_a_new_event_starts_on_its_signal_start_date(grouping):
    start = grouping.now - timedelta(days=12)

    payload = grouping.run(members=[_member(start)])

    assert payload["startedAt"] == _iso(start)


def test_a_joining_signal_moves_the_start_earlier(grouping):
    stored = _iso(grouping.now - timedelta(days=3))
    start = grouping.now - timedelta(days=9)

    payload = grouping.run(members=[_member(start)], target=_target(grouping.now, stored))

    assert payload["startedAt"] == _iso(start)


def test_a_joining_signal_with_a_later_start_keeps_the_stored_one(grouping):
    stored = _iso(grouping.now - timedelta(days=9))
    start = grouping.now - timedelta(days=3)

    payload = grouping.run(members=[_member(start)], target=_target(grouping.now, stored))

    assert "startedAt" not in payload


def test_a_signal_with_no_start_date_writes_no_start(grouping):
    payload = grouping.run(members=[_member(None)])

    assert "startedAt" not in payload


def test_a_start_date_older_than_the_limit_is_not_used(grouping):
    start = grouping.now - timedelta(days=200)

    payload = grouping.run(members=[_member(start)])

    assert "startedAt" not in payload


@pytest.mark.parametrize("accuracy", ["WEEK", "MONTH", "YEAR", None])
def test_a_start_date_less_precise_than_a_day_is_not_used(grouping, accuracy):
    start = grouping.now - timedelta(days=12)

    payload = grouping.run(members=[{"id": "sig-1", "startDate": _iso(start), "startDateAccuracy": accuracy}])

    assert "startedAt" not in payload


def test_a_new_event_prefers_its_signal_start_date_over_an_earlier_llm_date(grouping):
    start = grouping.now - timedelta(days=6)
    llm = (grouping.now - timedelta(days=11)).date().isoformat()

    payload = grouping.run(members=[_member(start)], llm_start=llm)

    assert payload["startedAt"] == _iso(start)


def test_a_joining_signal_start_date_beats_an_earlier_llm_date(grouping):
    stored = _iso(grouping.now - timedelta(days=3))
    start = grouping.now - timedelta(days=6)
    llm = (grouping.now - timedelta(days=11)).date().isoformat()

    payload = grouping.run(members=[_member(start)], target=_target(grouping.now, stored), llm_start=llm)

    assert payload["startedAt"] == _iso(start)


def test_the_llm_date_is_used_when_no_signal_has_a_start_date(grouping):
    llm = (grouping.now - timedelta(days=11)).date().isoformat()

    payload = grouping.run(members=[_member(None)], llm_start=llm)

    assert payload["startedAt"] == llm


def test_the_llm_date_is_used_when_the_signal_start_date_is_older_than_the_limit(grouping):
    start = grouping.now - timedelta(days=200)
    llm = (grouping.now - timedelta(days=11)).date().isoformat()

    payload = grouping.run(members=[_member(start)], llm_start=llm)

    assert payload["startedAt"] == llm
