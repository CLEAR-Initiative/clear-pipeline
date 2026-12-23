import io
import zipfile
from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import Mock, patch

import pytest
from openpyxl import load_workbook

from clear_pipeline.defs.gx_pipeline import inso_weekly
from clear_pipeline.providers import inso
from clear_pipeline.providers.inso import InsoParseError
from clear_pipeline.providers.llm import EmptyResponseError, TruncatedResponseError, UnusableResponseError
from tests.golden.inso.make_fixtures import WEEKLY_HEADER, WEEKLY_LIST, WEEKLY_ROWS, build, weekly_excel
from tests.test_inso_gx import Harness, _signal

WEEKLY = "12_weekly_list"
ROBBERY = "Armed men robbed an NGO vehicle in Omdurman."
STRIKE_ID = "inso:weekly:SYN:10001A01:2026-10-19"


@pytest.fixture
def h(tmp_path, fake_redis):
    return Harness(tmp_path, fake_redis)


def _weekly_report(*changes: tuple[str, object]) -> inso.InsoReport:
    row: list[object] = [*WEEKLY_ROWS[0]]
    for column, value in changes:
        row[WEEKLY_HEADER.index(column)] = value
    return inso.InsoReport(
        message_id=None, subject="s", sent_at=datetime(2026, 10, 26, 6, tzinfo=UTC), text="t",
        excel_files=(weekly_excel(WEEKLY_HEADER, [row]),),
    )


@pytest.mark.parametrize("column, value", [
    ("Date", "19/10/2026"), ("Latitude", None), ("Latitude", 136.279), ("Longitude", "25.3"), ("Narrative", " "), ("ID", None),
])
def test_a_weekly_row_without_a_usable_value_is_refused_by_its_number(column, value):
    (row,) = inso_weekly.read_excel(_weekly_report((column, value))).rows
    assert (row.number, row.cells, row.refused) == (4, None, f"no usable {column}")


def test_an_unreadable_excel_file_is_refused():
    report = replace(_weekly_report(), excel_files=(b"not a workbook",))
    with pytest.raises(InsoParseError, match="cannot be read"):
        inso_weekly.read_excel(report)


@pytest.mark.parametrize("part", ["xl/workbook.xml", "xl/worksheets/sheet1.xml"])
def test_an_excel_file_with_a_broken_xml_part_is_refused(part):
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(weekly_excel(WEEKLY_HEADER, WEEKLY_ROWS))) as good, zipfile.ZipFile(out, "w") as bad:
        for name in good.namelist():
            bad.writestr(name, good.read(name)[:-20] if name == part else good.read(name))
    with pytest.raises(InsoParseError, match="cannot be read"):
        inso_weekly.read_excel(replace(_weekly_report(), excel_files=(out.getvalue(),)))


def test_a_stray_cell_far_away_does_not_widen_every_row():
    workbook = load_workbook(io.BytesIO(weekly_excel(WEEKLY_HEADER, WEEKLY_ROWS)))
    workbook.worksheets[1].cell(row=200_000, column=16_000, value="x")
    out = io.BytesIO()
    workbook.save(out)
    incidents, acronyms = inso_weekly._sheets(out.getvalue())
    assert (len(incidents), [len(row) for _number, row in acronyms]) == (6, [2, 16_000])


def test_a_figure_the_narrative_does_not_state_is_left_empty_and_stays_out_of_the_log(caplog):
    answer = {"source_text": "", "description": "", "title": "t", "event_type": "attack", "relevance": "RELEVANT",
              "killed": 3, "killed_words": "Three", "injured": 40, "injured_words": "40"}
    llm = Mock()
    llm.complete_structured.return_value = inso.Incident.model_validate(answer)
    with patch.object(inso_weekly, "make_llm_provider", return_value=llm):
        (row,) = inso_weekly.read_narratives(inso_weekly.read_excel(_weekly_report())).rows
    assert row.incident is not None
    assert (row.incident.killed, row.incident.injured) == (3, None)
    assert "40" not in caplog.text


def _send(h, raw: bytes) -> None:
    h.folder.messages = [*(h.folder.messages or []), (len(h.folder.messages or []) + 1, raw)]


def _weekly_eml(rows: list[list], header: list | None = None) -> bytes:
    return build(WEEKLY, {**WEEKLY_LIST, "excel": (header or WEEKLY_HEADER, rows)})


def test_each_row_of_the_weekly_list_becomes_one_signal_with_its_own_date_and_point(h):
    h.folder.add(WEEKLY)
    assert h.run().success
    assert {x: (s["startDate"], s["startDateAccuracy"], s["lat"], s["lng"]) for x in h.gold for s in [_signal(h, x)]} == {
        "inso:weekly:SYN:10001A01:2026-10-19": ("2026-10-19", "DAY", 13.6279, 25.3494),
        "inso:weekly:SYN:10002A02:2026-10-21": ("2026-10-21", "DAY", 15.6445, 32.4777),
        "inso:weekly:SYN:10003A03:2026-10-22": ("2026-10-22", "DAY", 12.0489, 24.8807),
        "inso:weekly:SYN:10004A04:2026-10-06": ("2026-10-06", "DAY", 15.451, 36.4),
    }
    assert sorted(c["externalId"] for c in h.created) == sorted(h.gold)
    assert {_signal(h, x)["publishedAt"] for x in h.gold} == {"2026-10-26T06:00:00+00:00"}
    assert all(c["contentHash"] == inso.content_hash(c["rawData"]) for c in h.created)


def test_a_weekly_signal_carries_the_narrative_its_type_and_its_casualties(h):
    h.folder.add(WEEKLY)
    h.run()
    strike, robbery, shelling = (
        _signal(h, f"inso:weekly:{x}") for x in
        ("SYN:10001A01:2026-10-19", "SYN:10002A02:2026-10-21", "SYN:10003A03:2026-10-22")
    )
    assert strike["description"] == "A drone strike hit a market in El Fasher. Three civilians were killed and 12 were injured."
    assert (strike["casualties"], "casualties" in robbery, shelling["casualties"]) == (15, False, 0)
    row = h.gold["inso:weekly:SYN:10001A01:2026-10-19"]
    assert (row["relevanceScore"], row["severity"]) == (1.0, 4)
    assert row["glideCode"] == inso.event_code("air / drone strike")


def test_the_same_weekly_list_sent_twice_creates_nothing_new_and_no_alert(h):
    h.folder.add(WEEKLY)
    h.run()
    _send(h, _weekly_eml(WEEKLY_ROWS).replace(b"synthetic-12", b"synthetic-99"))
    with patch.object(inso_weekly, "capture_message") as alert:
        assert h.run().success
    assert (h.created, len(h.gold), alert.call_count) == ([], 4, 0)
    assert sorted(u["externalId"] for u in h.updated) == sorted(h.gold)


def test_a_known_id_with_another_date_is_a_new_signal_and_raises_one_alert(h):
    h.folder.add(WEEKLY)
    h.run()
    _send(h, _weekly_eml([[datetime(2026, 10, 27), *row[1:]] for row in WEEKLY_ROWS[:2]]))
    with patch.object(inso_weekly, "capture_message") as alert:
        assert h.run().success
    assert len(h.created) == 2
    ((message,), _), = alert.call_args_list
    assert "2 of 2 row(s)" in message and "SYN:" not in message


@pytest.mark.parametrize("raw, reason", [
    pytest.param(build(WEEKLY, {k: v for k, v in WEEKLY_LIST.items() if k != "excel"}), "expected one Excel file", id="no-file"),
    pytest.param(
        _weekly_eml([row[:12] for row in WEEKLY_ROWS], WEEKLY_HEADER[:12]), "no column ID", id="no-id-column",
    ),
])
def test_a_weekly_list_without_its_file_or_a_column_is_quarantined(h, raw, reason):
    _send(h, raw)
    assert not h.run().success
    (sidecar,) = [meta for meta in h.quarantine().values() if "stage" in meta]
    assert (sidecar["stage"], reason in sidecar["reason"], h.created) == ("extract", True, [])


def _changed(row: list, **values) -> list:
    return [values.get(name, cell) for name, cell in zip(WEEKLY_HEADER, row, strict=True)]


def _refused_rows(h) -> dict[str, str]:
    (sidecar,) = [meta for meta in h.quarantine().values() if "refusedRows" in meta]
    return sidecar["refusedRows"]


def test_only_the_rows_with_a_bad_answer_are_held_and_a_replay_reads_only_those(h):
    good = h.llm.narratives[ROBBERY]
    h.llm.narratives[ROBBERY] = {**good, "event_type": "no such type"}
    h.folder.add(WEEKLY)
    result = h.run()
    assert not h.check(result, "quarantine_empty").passed
    assert [c["externalId"] for c in h.created] == [STRIKE_ID, "inso:weekly:SYN:10003A03:2026-10-22"]
    assert list(_refused_rows(h)) == ["5", "7"]
    assert all("bad LLM answer" in reason and "no such type" in reason for reason in _refused_rows(h).values())

    assert not h.run(replay=True).success
    assert list(_refused_rows(h)) == ["5", "7"]

    h.llm.narratives[ROBBERY] = good
    h.llm.calls.clear()
    assert h.run(replay=True).success
    assert h.llm.calls == [ROBBERY, ROBBERY]
    assert (len(h.created), len(h.gold), h.quarantine()) == (2, 4, {})


@pytest.mark.parametrize("error", [TruncatedResponseError, EmptyResponseError, UnusableResponseError])
def test_an_unusable_llm_answer_holds_only_its_row(h, error):
    real = h.llm.complete_structured

    def fail_on_the_strike(*, user, schema, **kw):
        if "drone strike" in user:
            raise error("SECRET")
        return real(user=user, schema=schema, **kw)

    h.folder.add(WEEKLY)
    with patch.object(h.llm, "complete_structured", side_effect=fail_on_the_strike):
        h.run()
    assert (len(h.created), _refused_rows(h)) == (3, {"4": f"bad LLM answer: {error.__name__}"})


def test_an_invalid_llm_answer_names_the_field_and_not_its_value(h):
    h.llm.narratives[str(WEEKLY_ROWS[0][8])]["killed"] = -77
    h.folder.add(WEEKLY)
    h.run()
    assert (len(h.created), _refused_rows(h)) == (3, {"4": "bad LLM answer: invalid killed"})


def test_a_provider_outage_fails_the_run_and_the_next_poll_retries(h):
    h.folder.add(WEEKLY)
    h.llm.down = True
    assert not h.run().success
    assert (h.created, h.quarantine(), h.cursor) == ([], {}, None)
    h.llm.down = False
    assert h.run().success
    assert len(h.created) == 4


@pytest.mark.parametrize("change, differs", [
    ({"Latitude": 13.7}, "other coordinates (known (13.6279, 25.3494), this row (13.7, 25.3494))"),
    ({"Narrative": ROBBERY}, "other narrative"),
])
@pytest.mark.parametrize("when", ["same file", "same run", "later run"])
def test_a_row_that_clashes_with_a_known_signal_is_held_and_the_first_one_stays(h, change, differs, when):
    strike, robbery = WEEKLY_ROWS[:2]
    clash = _changed(strike, **change)
    files = {
        "same file": [[strike, clash, robbery]], "same run": [[strike], [clash, robbery]], "later run": [[strike]],
    }[when]
    for rows in files:
        _send(h, _weekly_eml(rows))
    h.run()
    if when == "later run":
        _send(h, _weekly_eml([clash, robbery]))
        h.run()
    assert set(h.gold) == {STRIKE_ID, "inso:weekly:SYN:10002A02:2026-10-21"}
    assert (_signal(h, STRIKE_ID)["lat"], _signal(h, STRIKE_ID)["description"]) == (strike[6], strike[8])
    (reason,) = _refused_rows(h).values()
    known = f"{STRIKE_ID} (row 4 of the list sent 2026-10-26T06:00:00+00:00)"
    assert reason == f"same ID and date as the known Signal {known}: {differs}"
    (logged,) = [meta["reason"] for meta in h.quarantine().values() if "refusedRows" in meta]
    assert logged.startswith("1 row(s) refused, see refusedRows: ") and "SYN:" not in logged


def test_two_weekly_lists_that_share_a_row_both_go_through_in_one_run(h):
    _send(h, _weekly_eml(WEEKLY_ROWS[:2]))
    _send(h, _weekly_eml(WEEKLY_ROWS[1:3]))
    assert h.run().success
    assert (len(h.created), h.quarantine()) == (3, {})


@pytest.mark.parametrize("one_file", [True, False])
def test_an_id_first_seen_with_two_dates_in_one_run_raises_one_alert(h, one_file):
    moved = _changed(WEEKLY_ROWS[0], Date=datetime(2026, 10, 27))
    for rows in [[WEEKLY_ROWS[0], moved]] if one_file else [[WEEKLY_ROWS[0]], [moved]]:
        _send(h, _weekly_eml(rows))
    with patch.object(inso_weekly, "capture_message") as alert:
        assert h.run().success
    assert (len(h.created), alert.call_count) == (2, 1)
