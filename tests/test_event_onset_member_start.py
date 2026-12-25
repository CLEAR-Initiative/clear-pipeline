from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from clear_pipeline.providers import event as ev
from clear_pipeline.providers.classify import SignalClassification

_NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)
_REF = "2026-12-18T12:00:00Z"


def _day(days_ago: int) -> str:
    return (_NOW - timedelta(days=days_ago)).date().isoformat()


def _member(days_ago: int | None, accuracy: str | None = "DAY") -> dict:
    if days_ago is None:
        return {"startDate": None, "startDateAccuracy": None}
    return {"startDate": f"{_day(days_ago)}T00:00:00.000Z", "startDateAccuracy": accuracy}


def test_the_earliest_signal_start_date_wins():
    assert ev._event_onset([_member(3), _member(9)], reference_ts=_REF) == _member(9)["startDate"]


def test_an_earlier_text_or_llm_date_beats_a_signal_start_date():
    assert ev._event_onset([_member(6)], _day(11), _day(12), reference_ts=_REF) == _day(12)


def test_a_signal_start_date_beats_a_later_text_or_llm_date():
    assert ev._event_onset([_member(6)], _day(3), _day(4), reference_ts=_REF) == _member(6)["startDate"]


def test_the_text_and_llm_dates_are_used_when_no_signal_has_a_start_date():
    assert ev._event_onset([_member(None)], _day(11), _day(12), reference_ts=_REF) == _day(12)


def test_a_signal_start_date_older_than_the_limit_falls_back_to_the_estimates():
    assert ev._event_onset([_member(200)], _day(11), reference_ts=_REF) == _day(11)


@pytest.mark.parametrize("accuracy", ["WEEK", "MONTH", "YEAR", None])
def test_a_start_date_less_precise_than_a_day_is_not_used(accuracy):
    assert ev._event_onset([_member(6, accuracy)], _day(11), reference_ts=_REF) == _day(11)


def test_no_date_anywhere_gives_no_onset():
    assert ev._event_onset([_member(None)], None, None, reference_ts=_REF) is None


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

    def run(
        *, start: datetime | None, llm: datetime | None, stored: datetime | None = None
    ) -> dict:
        state.members = [{
            "startDate": start.isoformat() if start else None,
            "startDateAccuracy": "DAY" if start else None,
        }]
        state.rewrite = SimpleNamespace(start_date=llm.date().isoformat()) if llm else None
        state.active = []
        if stored is not None:
            state.active = [{
                "id": "evt-1",
                "lastSignalCreatedAt": now.isoformat(),
                "types": ["OT"],
                "startedAt": stored.isoformat(),
            }]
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
            ts=now.isoformat(),
            location_name="Somewhere",
            primary=None,
        )
        return calls[-1][1] if calls else {}

    return SimpleNamespace(run=run, now=now)


def test_a_new_event_starts_on_its_signal_start_date_when_it_is_the_earliest(grouping):
    start = grouping.now - timedelta(days=6)

    payload = grouping.run(start=start, llm=grouping.now - timedelta(days=4))

    assert payload["startedAt"] == start.isoformat()


def test_a_new_event_starts_on_an_earlier_llm_date(grouping):
    llm = grouping.now - timedelta(days=11)

    payload = grouping.run(start=grouping.now - timedelta(days=6), llm=llm)

    assert payload["startedAt"] == llm.date().isoformat()


def test_a_joining_signal_moves_the_start_to_its_earlier_start_date(grouping):
    start = grouping.now - timedelta(days=6)

    payload = grouping.run(
        start=start,
        llm=grouping.now - timedelta(days=4),
        stored=grouping.now - timedelta(days=3),
    )

    assert payload["startedAt"] == start.isoformat()


def test_a_joining_signal_with_no_start_date_falls_back_to_the_llm_date(grouping):
    llm = grouping.now - timedelta(days=11)

    payload = grouping.run(start=None, llm=llm, stored=grouping.now - timedelta(days=3))

    assert payload["startedAt"] == llm.date().isoformat()


def test_a_joining_signal_start_date_older_than_the_limit_is_not_written(grouping):
    payload = grouping.run(
        start=grouping.now - timedelta(days=200),
        llm=None,
        stored=grouping.now - timedelta(days=3),
    )

    assert "startedAt" not in payload
