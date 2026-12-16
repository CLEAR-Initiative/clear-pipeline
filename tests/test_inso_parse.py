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
    "14_report",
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
        message_id=None, subject="s", published_at="2026-10-22T00:00:00+00:00", text=f"Ref A1 Sudan\n{text}",
    )
    incident = {"source_text": text, "title": "t", "description": "d", "event_type": "attack",
                "relevance": "RELEVANT", **fields}
    answer = {"email_type": "ALERT", "serial": "A1", "country": "Sudan", "country_in_english": "Sudan", "incidents": [incident]}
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


def test_a_weekly_list_is_refused_by_type():
    with pytest.raises(InsoParseError, match="WEEKLY_LIST"):
        _read("12_weekly_list")


def test_a_monthly_report_is_accepted_without_an_incident_or_a_serial():
    answer = _read("13_monthly_report")
    assert (answer.incidents, answer.serial, answer.country_in_english) == ([], "", "Sudan")


@pytest.mark.parametrize("change, reason", [
    pytest.param({"analysis_text": " "}, "no text", id="no-text"),
    pytest.param({"country": ""}, "country", id="no-single-country"),
    pytest.param({"country": "Chad"}, "country", id="country-not-in-the-email"),
])
def test_a_monthly_report_without_a_text_or_a_country_is_refused(change, reason):
    with pytest.raises(InsoParseError, match=reason):
        _read("13_monthly_report", {**_answer("13_monthly_report"), **change})


@pytest.mark.parametrize("change, reason", [
    pytest.param({"incidents": []}, "no incident", id="no-incident"),
    pytest.param({"serial": " "}, "serial", id="no-serial"),
    pytest.param({"serial": "SDN/Khartoum/IR/1/A1"}, "serial", id="invented-serial"),
    pytest.param({"serial": "SDN/Khartoum/IR/20262210/A1"}, "serial", id="serial-without-its-suffix"),
    pytest.param({"serial": "Khartoum/IR/20262210/A1-U1"}, "serial", id="serial-without-its-start"),
    pytest.param({"country": "Chad"}, "country", id="country-not-in-the-email"),
    pytest.param({"country": ""}, "country", id="no-country"),
])
def test_an_answer_the_email_does_not_support_is_refused(change, reason):
    with pytest.raises(InsoParseError, match=reason):
        _read("10_alert_update", {**_answer("10_alert_update"), **change})


def test_an_original_serial_is_refused_when_the_email_also_prints_the_update():
    raw = _eml("10_alert_update").replace(b"<h3>Initial report</h3>", b"<h3>Initial report</h3><p>SDN/Khartoum/IR/20262210/A1</p>")
    answer = {**_answer("10_alert_update"), "serial": "SDN/Khartoum/IR/20262210/A1"}
    with (
        patch.object(inso, "make_llm_provider", return_value=FakeLLM(answer)),
        pytest.raises(InsoParseError, match="serial"),
    ):
        inso.read_email(inso.parse(raw))


def test_spaces_around_the_serial_do_not_reach_the_signal_id():
    assert _read("09_alert", {**_answer("09_alert"), "serial": " SDN/Khartoum/IR/20262210/A1\n"}).serial == (
        "SDN/Khartoum/IR/20262210/A1"
    )


def test_a_serial_glued_to_its_bold_label_is_accepted():
    printed = b"SDN/Khartoum/IR/20262210/A1"
    raw = _eml("09_alert")
    assert raw.count(printed) == 1
    glued = raw.replace(printed, b'<span style="font-weight: 700;">Reference</span>' + printed)
    with patch.object(inso, "make_llm_provider", return_value=FakeLLM(_answer("09_alert"))):
        assert inso.read_email(inso.parse(glued)).serial == printed.decode()


def test_an_incident_taken_from_the_analysis_is_accepted():
    answer = _answer("08_report_correction")
    sentence = "On 02 October, a drone strike on Kutum killed five civilians."
    answer["incidents"].append({
        **answer["incidents"][0], "source_text": sentence, "place": "Kutum", "start_day": 2,
        "killed": 5, "killed_words": "five", "injured": None, "injured_words": "",
    })
    assert [i.source_text for i in _read("08_report_correction", answer).incidents][1] == sentence


@pytest.mark.parametrize("report_date, start_day, start_month", [
    pytest.param("2026-03-10", 2, 10, id="day-and-month-swapped"),
    pytest.param("2025-10-22", 22, 10, id="wrong-year"),
    pytest.param("2026-10-22", 2, 11, id="update-keeps-the-date-of-the-first-alert"),
])
def test_an_incident_whose_year_the_report_and_the_email_disagree_on_is_refused(report_date, start_day, start_month):
    answer = {**_answer("09_alert"), "report_date": report_date}
    answer["incidents"][0].update(start_day=start_day, start_month=start_month)
    raw = _eml("09_alert").replace(b"Thu, 22 Oct 2026", b"Mon, 02 Nov 2026")
    with (
        patch.object(inso, "make_llm_provider", return_value=FakeLLM(answer)),
        pytest.raises(InsoParseError, match="year"),
    ):
        inso.read_email(inso.parse(raw))


def test_a_list_item_is_quoted_with_the_sentence_that_introduces_the_list():
    text = "On 30 November, three strikes hit Nyala. These incidents include:\n* A strike on a market.\n* A strike on a school."
    quote = "On 30 November, three strikes hit Nyala. These incidents include: A strike on a school."
    assert _read_incident(text, source_text=quote).source_text == quote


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


@pytest.mark.parametrize("text, words, count", [
    ("The strike killed 3 people.", "3", 3),
    ("The strike killed three people.", "three", 3),
    ("Three people were killed.", "Three", 3),
    ("La frappe a tué trois civils.", "trois", 3),
    ("La frappe a tué vingt et une personnes.", "vingt et une", 21),
    ("The strike killed thirty people.", "thirty", 30),
    ("The strike killed twenty-three people.", "twenty-three", 23),
    ("The strike killed two hundred people.", "two hundred", 200),
    ("The strike killed one hundred and fifty people.", "one hundred and fifty", 150),
    ("La frappe a tué dix-sept civils.", "dix-sept", 17),
    ("La frappe a tué soixante-douze civils.", "soixante-douze", 72),
    ("La frappe a tué cent quatre-vingt-dix civils.", "cent quatre-vingt-dix", 190),
    ("La frappe a tué deux mille civils.", "deux mille", 2000),
    ("The strike killed 1,200 people.", "1,200", 1200),
    ("La frappe a tué 1 200 civils.", "1 200", 1200),
    ("A guard was killed.", "A", 1),
    ("Another guard was killed.", "Another", 1),
    ("Un autre garde a été tué.", "Un autre", 1),
    ("No deaths were reported.", "No", 0),
    ("Neither deaths nor injuries were reported.", "Neither", 0),
    ("Aucun mort n'a été signalé.", "Aucun", 0),
    ("Personne n'a été tué.", "Personne", 0),
    ("The strike killed an unspecified number of people.", "", None),
])
def test_a_casualty_figure_stated_in_the_text_is_kept(text, words, count):
    assert _read_incident(text, killed=count, killed_words=words).killed == count


@pytest.mark.parametrize("field", ["killed", "injured"])
@pytest.mark.parametrize("text, words, count", [
    pytest.param("The strike killed three people.", "four", 4, id="words-not-in-the-text"),
    pytest.param("The strike killed three people.", "", 3, id="no-words"),
    pytest.param("The strike killed three people.", "three", 4, id="another-number-word"),
    pytest.param("The strike killed thirty people.", "thirty", 3, id="another-ten"),
    pytest.param("The strike killed two hundred people.", "two hundred", 2, id="another-compound-number"),
    pytest.param("The strike killed several people.", "several", 5, id="no-number-in-the-word"),
    pytest.param("The strike killed three or four people.", "three or four", 4, id="a-range-is-not-a-number"),
    pytest.param("The strike killed 13 people.", "13", 3, id="part-of-a-number"),
    pytest.param("The strike killed 13 people.", "3", 3, id="words-cut-from-a-number"),
    pytest.param("La frappe a tué 1 200 civils.", "1 200", 200, id="end-of-a-number"),
    pytest.param("The number of deaths is not known.", "not", 0, id="unknown-is-not-zero"),
    pytest.param("No deaths were reported.", "No", 4, id="none-is-not-four"),
])
def test_a_casualty_figure_the_text_does_not_state_is_refused(field, text, words, count):
    with pytest.raises(InsoParseError, match=f"{field} {count}"):
        _read_incident(text, **{field: count, f"{field}_words": words})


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
