import json
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import patch

import pytest

from clear_pipeline.providers import inso, location, mailbox_source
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
    with patch.object(mailbox_source, "make_llm_provider", return_value=FakeLLM(answer or _answer(name))):
        return inso.read_email(inso.parse(_eml(name)))


def _read_incident(text: str, **fields) -> inso.Incident:
    report = inso.InsoReport(
        message_id=None, subject="s", sent_at=datetime(2026, 10, 22, tzinfo=UTC), text=f"Ref A1 Sudan\n{text}",
    )
    incident = {"source_text": text, "title": "t", "description": "d", "event_type": "attack",
                "relevance": "RELEVANT", **fields}
    answer = {"email_type": "ALERT", "serial": "A1", "country": "Sudan", "country_in_english": "Sudan", "incidents": [incident]}
    with patch.object(mailbox_source, "make_llm_provider", return_value=FakeLLM(answer)):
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


def test_an_empty_body_raises():
    raw = b"From: a@b.example\nDate: Wed, 14 Oct 2026 16:05:00 +0000\nContent-Type: text/html\n\n<p>&nbsp;</p>\n"
    with pytest.raises(InsoParseError, match="empty body"):
        inso.parse(raw)


@pytest.mark.parametrize("name", REPORTS_AND_ALERTS)
def test_every_report_and_alert_layout_passes_the_checks(name):
    assert _read(name).model_dump(mode="json")["serial"] == _answer(name)["serial"]


def test_one_call_sends_the_subject_and_the_whole_email():
    llm = FakeLLM(_answer("09_alert"))
    report = inso.parse(_eml("09_alert"))
    with patch.object(mailbox_source, "make_llm_provider", return_value=llm):
        inso.read_email(report)
    (user,) = llm.users
    assert report.subject in user and report.text in user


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
        patch.object(mailbox_source, "make_llm_provider", return_value=FakeLLM(answer)),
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
    with patch.object(mailbox_source, "make_llm_provider", return_value=FakeLLM(_answer("09_alert"))):
        assert inso.read_email(inso.parse(glued)).serial == printed.decode()


def test_an_incident_taken_from_the_analysis_is_accepted():
    answer = _answer("08_report_correction")
    sentence = "On 02 October, a drone strike on Kutum killed five civilians."
    answer["incidents"].append({
        **answer["incidents"][0], "source_text": sentence, "place": "Kutum", "start_day": 2,
        "killed": 5, "killed_words": "five", "injured": None, "injured_words": "",
    })
    assert [i.source_text for i in _read("08_report_correction", answer).incidents][1] == sentence


@pytest.mark.parametrize("reported, sent, day, month, expected", [
    pytest.param(date(2025, 10, 22), date(2026, 11, 2), 22, 10, date(2025, 10, 22), id="forwarded-a-year-late"),
    pytest.param(date(2026, 10, 22), date(2026, 11, 2), 2, 11, date(2026, 11, 2), id="update-keeps-the-date-of-the-first-alert"),
    pytest.param(date(2027, 1, 2), date(2027, 1, 2), 30, 12, date(2026, 12, 30), id="december-incident-in-a-january-report"),
])
def test_the_year_of_an_incident_comes_from_the_date_and_time_of_the_report(reported, sent, day, month, expected):
    assert _dates(reported, sent, start_day=day, start_month=month).start == expected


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
def test_a_casualty_figure_the_text_does_not_state_is_left_empty(field, text, words, count):
    incident = _read_incident(text, **{field: count, f"{field}_words": words})
    assert (getattr(incident, field), getattr(incident, f"{field}_words")) == (None, "")


@pytest.mark.parametrize("text, field, words, count", [
    ("Four guards were killed and another was injured.", "injured", "another was injured", 1),
    ("Three civilians were killed and 12 were injured.", "injured", "12", 12),
    ("Three civilians were killed and 12 were injured.", "killed", "Three", 3),
    ("This resulted in four fatalities and nine injuries.", "injured", "nine", 9),
    ("No casualties were reported.", "injured", "No", 0),
    ("Aucun blessé n'a été signalé.", "injured", "Aucun", 0),
    ("Gunmen attacked the convoy, injuring one driver.", "injured", "one", 1),
    ("The strike hit the market, killing two traders.", "killed", "two", 2),
    ("One guard was injured.", "injured", "one", 1),
])
def test_a_figure_is_kept_when_its_words_sit_next_to_a_casualty_term_of_its_field(text, field, words, count):
    assert getattr(_read_incident(text, **{field: count, f"{field}_words": words}), field) == count


@pytest.mark.parametrize("text, field, words, count", [
    pytest.param("No injuries were reported.", "killed", "No", 0, id="no-injuries-says-nothing-of-deaths"),
    pytest.param("No access to the site. Three vehicles were burned.", "killed", "No", 0, id="none-word-about-something-else"),
    pytest.param("No access to the site; three vehicles were burned.", "injured", "three", 3, id="number-of-something-else"),
    pytest.param("Three civilians were killed and 12 were injured.", "killed", "12", 12, id="number-of-the-other-field"),
    pytest.param("No one was injured.", "killed", "aucun", 0, id="words-from-the-prompt-not-the-email"),
    pytest.param("A group of people was injured.", "injured", "A group", 1, id="an-article-in-a-longer-quote"),
    pytest.param("Two were killed and three were injured.", "injured", "Two were killed and three", 3, id="two-numbers"),
])
def test_a_figure_its_words_do_not_prove_for_its_field_is_left_empty(text, field, words, count):
    assert getattr(_read_incident(text, **{field: count, f"{field}_words": words}), field) is None


def _dates(reported: date, sent: date | None = None, **when) -> inso.IncidentDates:
    incident = inso.Incident(
        source_text="x", title="x", description="x", event_type="attack", relevance="RELEVANT", **when,
    )
    return inso.incident_dates(incident, reported, sent or reported)


def test_a_leap_day_before_a_non_leap_report_rolls_back_to_the_leap_year():
    dates = _dates(date(2025, 1, 15), start_day=29, start_month=2)
    assert (dates.start, dates.start_accuracy) == (date(2024, 2, 29), "DAY")


def test_a_leap_day_end_without_a_start_rolls_back_too():
    assert _dates(date(2025, 1, 15), end_day=29, end_month=2).end == date(2024, 2, 29)


def test_a_leap_day_in_a_non_leap_report_year_is_still_impossible():
    with pytest.raises(InsoParseError, match="impossible incident date"):
        _dates(date(2025, 2, 25), start_day=29, start_month=2)


COPIED_EN = "On 22 October, armed men robbed an NGO vehicle in Omdurman, Khartoum State. No casualties were reported."
COPIED_FR = "Le 23 octobre, une explosion a été entendue à Kassala."


def _signal_ids(name: str, *quotes: str) -> list[str]:
    answer = _answer(name)
    [incident] = answer["incidents"]
    uncounted = {"killed": None, "injured": None, "killed_words": "", "injured_words": ""}
    answer["incidents"] = [{**incident, **uncounted, "source_text": quote} for quote in quotes]
    inputs = inso.build_inso_signal_inputs(
        inso.parse(_eml(name)), inso.EmailAnswer.model_validate(answer), "source", location.Country("sudan"),
    )
    return [i["externalId"].removeprefix(f"inso:{answer['serial']}:") for i in inputs]


@pytest.mark.parametrize("name, copied", [("10_alert_update", COPIED_EN), ("11_alert_update_fr", COPIED_FR)])
def test_an_incident_copied_from_the_initial_report_becomes_no_signal(name, copied):
    [incident] = _answer(name)["incidents"]
    assert _signal_ids(name, copied, incident["source_text"]) == ["2", "analysis"]


def test_an_incident_quoted_partly_from_the_update_is_kept():
    [incident] = _answer("10_alert_update")["incidents"]
    assert _signal_ids("10_alert_update", f"{incident['source_text']} {COPIED_EN}") == ["1", "analysis"]


def test_an_email_whose_incidents_all_come_from_the_initial_report_is_refused():
    with pytest.raises(InsoParseError, match="initial report"):
        _signal_ids("10_alert_update", COPIED_EN)
