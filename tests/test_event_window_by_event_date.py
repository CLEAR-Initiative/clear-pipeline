"""The active window reads the event date: an event stays open while the latest
date its signals' incidents happened (`startDate`, else `publishedAt`) is within
ACTIVE_EVENTS_WINDOW_DAYS of today, whenever those signals were published."""

from datetime import UTC, datetime
from unittest.mock import patch

from clear_pipeline.providers import event as ev

NOW = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)  # cutoff: 2026-12-05


def _member(start=None, published="2026-12-08T09:00:00Z"):
    return {"id": "s", "startDate": start, "publishedAt": published}


def _open(members_by_event):
    events = [{"id": eid} for eid in members_by_event]
    with patch.object(ev.graphql, "event_members", side_effect=lambda eid, first=None: members_by_event[eid]):
        return [e["id"] for e in ev._open_by_event_date(events, now=NOW)]


def test_signal_event_date_prefers_start_date_over_publication():
    assert ev._signal_event_date(_member(start="2026-11-20")) == datetime(2026, 11, 20, tzinfo=UTC)
    assert ev._signal_event_date(_member()) == datetime(2026, 12, 8, tzinfo=UTC)
    assert ev._signal_event_date({"startDate": None, "publishedAt": None}) is None


def test_recently_published_report_of_an_old_incident_closes_the_event():
    # A late ACLED row: published today, about an incident 10 days ago.
    assert _open({"e1": [_member(start="2026-11-28")]}) == []


def test_latest_event_date_inside_the_window_keeps_it_open():
    assert _open({"e1": [_member(start="2026-11-20"), _member(start="2026-12-05")]}) == ["e1"]


def test_a_signal_without_start_date_counts_by_its_publication():
    assert _open({"e1": [_member(start=None, published="2026-12-06T00:00:00Z")]}) == ["e1"]


def test_an_event_whose_signals_give_no_date_stays_open():
    assert _open({"e1": [{"id": "s", "startDate": None, "publishedAt": None}]}) == ["e1"]


def test_only_the_newest_members_are_read():
    calls = []
    with patch.object(ev.graphql, "event_members",
                      side_effect=lambda eid, first=None: calls.append(first) or [_member()]):
        ev._open_by_event_date([{"id": "e1"}], now=NOW)
    assert calls == [ev.REWRITE_MEMBERS]
