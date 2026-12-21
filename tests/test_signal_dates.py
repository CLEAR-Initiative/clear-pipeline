from datetime import date

import pytest

from clear_pipeline.providers.signal import iso_day, signal_dates

_START = date(2026, 1, 1)
_END = date(2026, 1, 5)


def test_a_start_and_an_end_are_days_by_default():
    assert signal_dates(_START, _END) == {
        "startDate": "2026-01-01",
        "startDateAccuracy": "DAY",
        "endDate": "2026-01-05",
        "endDateAccuracy": "DAY",
    }


def test_each_date_keeps_its_own_accuracy():
    dates = signal_dates(_START, _END, start_accuracy="MONTH", end_accuracy="DAY")
    assert (dates["startDateAccuracy"], dates["endDateAccuracy"]) == ("MONTH", "DAY")


def test_a_missing_end_is_null():
    assert signal_dates(_START) == {
        "startDate": "2026-01-01",
        "startDateAccuracy": "DAY",
        "endDate": None,
        "endDateAccuracy": None,
    }


def test_an_end_without_a_start_is_kept():
    assert signal_dates(None, _END) == {
        "startDate": None,
        "startDateAccuracy": None,
        "endDate": "2026-01-05",
        "endDateAccuracy": "DAY",
    }


def test_no_dates_are_all_null():
    assert signal_dates(None, None) == dict.fromkeys(
        ("startDate", "startDateAccuracy", "endDate", "endDateAccuracy")
    )


def test_an_end_before_the_start_is_null():
    dates = signal_dates(_END, _START)
    assert dates["startDate"] == "2026-01-05"
    assert (dates["endDate"], dates["endDateAccuracy"]) == (None, None)


def test_a_one_day_period_keeps_its_end():
    assert signal_dates(_START, _START)["endDate"] == "2026-01-01"


@pytest.mark.parametrize("accuracy", [None, "MONTH"])
def test_the_accuracy_of_a_missing_date_is_null(accuracy):
    dates = signal_dates(None, None, start_accuracy=accuracy, end_accuracy=accuracy)
    assert (dates["startDateAccuracy"], dates["endDateAccuracy"]) == (None, None)


@pytest.mark.parametrize(
    ("value", "day"),
    [
        ("2026-01-01", _START),
        ("2026-01-01T12:00:00", _START),
        ("2026-01", None),
        ("2026-13-01", None),
        ("", None),
        (None, None),
        (20260101, None),
        ("not a date", None),
    ],
)
def test_iso_day_reads_the_calendar_day_or_none(value, day):
    assert iso_day(value) == day
