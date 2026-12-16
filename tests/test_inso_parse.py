import json
from datetime import date
from pathlib import Path
from unittest.mock import patch

import pytest

from clear_pipeline.providers import inso
from clear_pipeline.providers.inso import InsoParseError

GOLDEN = Path(__file__).parent / "golden" / "inso"
REPORTS_AND_ALERTS = [
    "01_multi_incident", "02_single_incident", "03_new_year", "04_html_only",
    "08_report_correction", "09_alert", "10_alert_update", "11_alert_update_fr",
]


def _eml(name: str) -> bytes:
    return (GOLDEN / f"{name}.eml").read_bytes()


def _answer(name: str) -> dict:
    return json.loads((GOLDEN / f"{name}.answer.json").read_text())


class FakeLLM:
    def __init__(self, answer: dict):
        self.answer = answer
        self.users: list[str] = []

    def complete_structured(self, *, user, schema, **_):
        self.users.append(user)
        return schema.model_validate(self.answer)


def _read(name: str, answer: dict | None = None) -> inso.EmailAnswer:
    with patch.object(inso, "make_llm_provider", return_value=FakeLLM(answer or _answer(name))):
        return inso.read_email(inso.parse(_eml(name)))


def _read_incident(text: str, **fields) -> inso.Incident:
    report = inso.InsoReport(
        message_id=None, sender="s", subject="s", published_at="2026-10-22T00:00:00+00:00", text=f"Ref A1\n{text}",
    )
    incident = {"source_text": text, "title": "t", "description": "d", "event_type": "attack",
                "relevance": "RELEVANT", **fields}
    answer = {"email_type": "ALERT", "serial": "A1", "country": "Sudan", "incidents": [incident]}
    with patch.object(inso, "make_llm_provider", return_value=FakeLLM(answer)):
        return inso.read_email(report).incidents[0]


def test_headings_and_paragraphs_become_lines_of_text():
    text = inso.parse(_eml("10_alert_update")).text
    assert "Updated advice\n\nNGOs can resume movements in Omdurman.\n\nInitial report" in text.replace("\n\n\n", "\n\n")


def test_style_content_is_not_text():
    assert "font-family" not in inso.parse(_eml("09_alert")).text


def test_missing_date_header_raises():
    raw = _eml("02_single_incident").replace(b"Date: Wed, 14 Oct 2026 16:05:00 +0000\n", b"")
    with pytest.raises(InsoParseError, match="Date"):
        inso.parse(raw)


def test_unknown_charset_raises():
    raw = _eml("04_html_only").replace(b'charset="utf-8"', b'charset="x-bogus"')
    with pytest.raises(InsoParseError, match="x-bogus"):
        inso.parse(raw)


@pytest.mark.parametrize("name", REPORTS_AND_ALERTS)
def test_every_report_and_alert_layout_passes_the_checks(name):
    assert _read(name).model_dump(mode="json")["serial"] == _answer(name)["serial"]


def test_one_call_sends_the_subject_and_the_whole_email():
    llm = FakeLLM(_answer("09_alert"))
    report = inso.parse(_eml("09_alert"))
    with patch.object(inso, "make_llm_provider", return_value=llm):
        inso.read_email(report)
    (user,) = llm.users
    assert report.subject in user and report.text in user


@pytest.mark.parametrize("name, email_type", [
    ("12_weekly_list", "WEEKLY_LIST"), ("13_monthly_report", "MONTHLY_REPORT"),
])
def test_an_email_that_is_not_a_report_or_alert_is_refused_by_type(name, email_type):
    with pytest.raises(InsoParseError, match=email_type):
        _read(name)


@pytest.mark.parametrize("change, reason", [
    pytest.param({"incidents": []}, "no incident", id="no-incident"),
    pytest.param({"serial": None}, "serial", id="no-serial"),
    pytest.param({"serial": "SDN/Khartoum/IR/1/A1"}, "serial", id="invented-serial"),
    pytest.param({"serial": "SDN/Khartoum/IR/20262210/A1"}, "serial", id="serial-without-its-suffix"),
    pytest.param({"report_date": "2025-10-22"}, "report_date", id="year-not-in-the-email"),
])
def test_an_answer_the_email_does_not_support_is_refused(change, reason):
    with pytest.raises(InsoParseError, match=reason):
        _read("10_alert_update", {**_answer("10_alert_update"), **change})


def test_a_report_date_with_day_and_month_swapped_is_refused():
    raw = _eml("09_alert").replace(b"22/10/2026 07:00", b"03/10/2026 07:00")
    answer = {**_answer("09_alert"), "report_date": "2026-03-10"}
    with (
        patch.object(inso, "make_llm_provider", return_value=FakeLLM(answer)),
        pytest.raises(InsoParseError, match="report_date"),
    ):
        inso.read_email(inso.parse(raw))


@pytest.mark.parametrize("change, reason", [
    pytest.param({"source_text": "Armed men stole a car."}, "not verbatim", id="invented-source-text"),
    pytest.param({"source_text": " "}, "not verbatim", id="empty-source-text"),
    pytest.param({"event_type": "spaceship landing"}, "spaceship landing", id="unknown-type"),
    pytest.param({"start_day": 31, "start_month": 2}, "impossible incident date", id="impossible-date"),
    pytest.param({"start_day": 0, "start_month": 10}, "impossible incident date", id="day-zero"),
    pytest.param({"end_day": 15, "end_month": None}, "has no month", id="end-day-without-month"),
    pytest.param({"start_day": 12, "start_month": 10, "end_day": 10, "end_month": 10}, "before it starts", id="end-first"),
])
def test_a_bad_incident_is_refused(change, reason):
    with pytest.raises(InsoParseError, match=reason):
        _read_incident("Armed men attacked a village.", **change)


@pytest.mark.parametrize("text, killed", [
    ("The strike killed 3 people.", 3),
    ("The strike killed three people.", 3),
    ("La frappe a tué trois civils.", 3),
    ("The strike killed twenty-one people.", 21),
    ("La frappe a tué vingt et un civils.", 21),
    ("La frappe a tué soixante-douze civils.", 72),
    ("La frappe a tué quatre-vingt-dix-neuf civils.", 99),
    ("The strike killed 1,200 people.", 1200),
    ("A guard was killed.", 1),
    ("La frappe a tué un civil.", 1),
    ("No deaths were reported.", 0),
    ("Aucun mort n'a été signalé.", 0),
    ("The strike killed an unspecified number of people.", None),
])
def test_a_casualty_figure_stated_in_the_text_is_kept(text, killed):
    assert _read_incident(text, killed=killed).killed == killed


@pytest.mark.parametrize("field", ["killed", "injured"])
@pytest.mark.parametrize("text, count", [
    ("The strike killed three people.", 4),
    ("The strike killed twenty-one people.", 20),
    ("The strike killed twenty-one people.", 1),
    ("La frappe a tué quatre-vingt-dix civils.", 4),
    ("The strike killed 13 people.", 3),
    ("The strike killed people.", 0),
])
def test_a_casualty_figure_the_text_does_not_state_is_refused(field, text, count):
    with pytest.raises(InsoParseError, match=f"{field} {count}"):
        _read_incident(text, **{field: count})


def _dates(reported: date, **when) -> inso.IncidentDates:
    incident = inso.Incident(
        source_text="x", title="x", description="x", event_type="attack", relevance="RELEVANT", **when,
    )
    return inso.incident_dates(incident, reported)


def test_a_leap_day_before_a_non_leap_report_rolls_back_to_the_leap_year():
    dates = _dates(date(2025, 1, 15), start_day=29, start_month=2)
    assert (dates.start, dates.start_accuracy) == (date(2024, 2, 29), "DAY")


def test_a_leap_day_end_without_a_start_rolls_back_too():
    assert _dates(date(2025, 1, 15), end_day=29, end_month=2).end == date(2024, 2, 29)


def test_a_leap_day_in_a_non_leap_report_year_is_still_impossible():
    with pytest.raises(InsoParseError, match="impossible incident date"):
        _dates(date(2025, 2, 25), start_day=29, start_month=2)
