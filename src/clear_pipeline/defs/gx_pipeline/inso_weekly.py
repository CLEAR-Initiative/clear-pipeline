import io
import logging
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from typing import Literal

from openpyxl import load_workbook
from openpyxl.utils.exceptions import InvalidFileException
from pydantic import BaseModel, ValidationError

from clear_pipeline.defs.gx_pipeline.silver_batch import SilverBatch
from clear_pipeline.providers.inso import (
    ID_PREFIX,
    Incident,
    InsoParseError,
    InsoReport,
    casualties,
    check_count,
    content_hash,
    event_code,
)
from clear_pipeline.providers.mailbox_source import squash
from clear_pipeline.providers.llm import (
    EmptyResponseError,
    TruncatedResponseError,
    UnusableResponseError,
    make_llm_provider,
)
from clear_pipeline.providers.observability import capture_message
from clear_pipeline.providers.signal import signal_dates
from clear_pipeline.providers.prompts.inso_email import NARRATIVE_PROMPT_VERSION, NARRATIVE_SYSTEM_PROMPT

WEEKLY_ID_PREFIX = f"{ID_PREFIX}weekly:"

_COLUMNS = ("Date", "Latitude", "Longitude", "Narrative", "ID")
_WORKERS = 8

logger = logging.getLogger(__name__)


class Cells(BaseModel):
    id: str
    day: date
    lat: float
    lng: float
    narrative: str


class WeeklyRow(BaseModel):
    number: int
    cells: Cells | None = None
    incident: Incident | None = None
    refused: str | None = None


class WeeklyList(BaseModel):
    email_type: Literal["WEEKLY_LIST"] = "WEEKLY_LIST"
    rows: list[WeeklyRow]

    @property
    def complete(self) -> bool:
        return all(row.incident or not row.cells for row in self.rows)


def _sheets(excel: bytes) -> list[list[tuple[int, tuple]]]:
    try:
        workbook = load_workbook(io.BytesIO(excel), read_only=True, data_only=True)
        sheets = []
        for sheet in workbook.worksheets:
            sheet.reset_dimensions()
            rows = enumerate(sheet.iter_rows(values_only=True), start=1)
            sheets.append([(number, row) for number, row in rows if any(cell is not None for cell in row)])
        return sheets
    except (InvalidFileException, zipfile.BadZipFile, KeyError, ValueError, OSError, SyntaxError) as e:
        raise InsoParseError(f"the Excel file cannot be read: {type(e).__name__}") from e


def _table(sheets: list[list[tuple[int, tuple]]]) -> tuple[dict[str, int], list[tuple[int, tuple]]]:
    found: dict[str, int] = {}
    for rows in sheets:
        for position, (_number, row) in enumerate(rows, start=1):
            names = {squash(str(cell)).casefold(): index for index, cell in enumerate(row) if cell is not None}
            columns = {name: names[name.casefold()] for name in _COLUMNS if name.casefold() in names}
            if len(columns) == len(_COLUMNS):
                return columns, rows[position:]
            found = max(found, columns, key=len)
    missing = [name for name in _COLUMNS if name not in found]
    raise InsoParseError(f"the Excel file has no column {', '.join(missing)}")


def _coordinate(value: object, limit: int) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float) or abs(value) > limit:
        return None
    return float(value)


def _row(number: int, values: dict[str, object]) -> WeeklyRow:
    day = values["Date"]
    usable = {
        "Date": day.date() if isinstance(day, datetime) else None,
        "Latitude": _coordinate(values["Latitude"], 90),
        "Longitude": _coordinate(values["Longitude"], 180),
        "Narrative": squash(str(values["Narrative"] or "")) or None,
        "ID": squash(str(values["ID"] or "")) or None,
    }
    unusable = [name for name, value in usable.items() if value is None]
    if unusable:
        return WeeklyRow(number=number, refused=f"no usable {', '.join(unusable)}")
    return WeeklyRow(number=number, cells=Cells.model_validate({
        "id": usable["ID"], "day": usable["Date"], "lat": usable["Latitude"], "lng": usable["Longitude"],
        "narrative": usable["Narrative"],
    }))


def read_excel(report: InsoReport) -> WeeklyList:
    if len(report.excel_files) != 1:
        raise InsoParseError(f"expected one Excel file in this WEEKLY_LIST, got {len(report.excel_files)}")
    columns, table = _table(_sheets(report.excel_files[0]))
    rows = [(number, {name: cells[index] if index < len(cells) else None for name, index in columns.items()}) for number, cells in table]
    filled = [_row(number, values) for number, values in rows if any(v is not None for v in values.values())]
    if not filled:
        raise InsoParseError("the Excel file has no incident")
    return WeeklyList(rows=filled)


def read_narratives(weekly: WeeklyList) -> WeeklyList:
    with ThreadPoolExecutor(max_workers=_WORKERS) as pool:
        return WeeklyList(rows=list(pool.map(_with_incident, weekly.rows)))


def _with_incident(row: WeeklyRow) -> WeeklyRow:
    if row.cells is None or row.incident is not None:
        return row
    try:
        return row.model_copy(update={"incident": _read_narrative(row.number, row.cells.narrative), "refused": None})
    except ValidationError as e:
        reason = f"invalid {', '.join(sorted({str(error['loc'][0]) for error in e.errors() if error['loc']}))}"
    except (EmptyResponseError, TruncatedResponseError, UnusableResponseError) as e:
        reason = type(e).__name__
    except InsoParseError as e:
        reason = str(e)
    return row.model_copy(update={"refused": f"bad LLM answer: {reason}"})


def _read_narrative(number: int, narrative: str) -> Incident:
    incident = make_llm_provider("extraction").complete_structured(
        system=NARRATIVE_SYSTEM_PROMPT,
        user=f"<narrative>\n{narrative}\n</narrative>",
        schema=Incident,
        max_tokens=2048,
        cache_key=NARRATIVE_PROMPT_VERSION,
    )
    event_code(incident.event_type)
    copied: dict = {"source_text": narrative, "description": narrative}
    for name, count, words in (
        ("killed", incident.killed, incident.killed_words),
        ("injured", incident.injured, incident.injured_words),
    ):
        try:
            check_count(name, count, squash(words), narrative)
        except InsoParseError:
            logger.warning("[inso] weekly row %s: %s is not stated in the narrative, left empty", number, name)
            copied[name] = None
    return incident.model_copy(update=copied)


def _signal_input(report: InsoReport, source_id: str, number: int, cells: Cells, incident: Incident) -> dict:
    day = cells.day.isoformat()
    raw_data = {
        "weekly_id": cells.id,
        "weekly_row": number,
        "latitude": cells.lat,
        "longitude": cells.lng,
        "incident": incident.model_dump(),
        "report": {
            "message_id": report.message_id,
            "subject": report.subject,
            "sent_at": report.sent_at.isoformat(),
            "email_type": "WEEKLY_LIST",
        },
    }
    return {
        "sourceId": source_id,
        "externalId": f"{WEEKLY_ID_PREFIX}{cells.id}:{day}",
        "publishedAt": report.sent_at.isoformat(),
        "title": incident.title,
        "description": cells.narrative,
        "severity": None,
        "lat": cells.lat,
        "lng": cells.lng,
        **signal_dates(cells.day),
        "rawData": raw_data,
        "contentHash": content_hash(raw_data),
        "_envelope": {"occurrence": True, "analysis": False},
        **casualties(incident),
    }


def _clash(signal: dict, known: dict) -> str | None:
    differs = []
    if signal["description"] != known["description"]:
        differs.append("other narrative")
    point, known_point = ((row["lat"], row["lng"]) for row in (signal, known))
    if point != known_point:
        differs.append(f"other coordinates (known {known_point}, this row {point})")
    if not differs:
        return None
    source = f"row {known['rawData']['weekly_row']} of the list sent {known['publishedAt']}"
    return f"same ID and date as the known Signal {known['externalId']} ({source}): {', '.join(differs)}"


def _alert_on_moved_ids(inputs: list[dict], known: dict[str, dict]) -> None:
    known_ids = {signal["rawData"].get("weekly_id") for signal in known.values()}
    new = {signal["externalId"]: signal["rawData"]["weekly_id"] for signal in inputs if signal["externalId"] not in known}
    moved = 0
    for weekly_id in new.values():
        moved += weekly_id in known_ids
        known_ids.add(weekly_id)
    if moved:
        capture_message(
            f"INSO weekly list: {moved} of {len(inputs)} row(s) reuse a known ID with another date",
            level="warning", fingerprint=["inso-weekly-id-reused"], source="inso",
        )


def silver_batch(
    report: InsoReport, weekly: WeeklyList, source_id: str, *, seen: dict[str, dict], stored: dict[str, dict],
) -> SilverBatch:
    inputs = [
        _signal_input(report, source_id, row.number, row.cells, row.incident)
        for row in weekly.rows if row.cells and row.incident
    ]
    _alert_on_moved_ids(inputs, {**stored, **seen})
    refused = {str(row.number): row.refused for row in weekly.rows if row.refused}
    this_run = dict(seen)
    kept = []
    for signal in inputs:
        external_id = signal["externalId"]
        known = this_run.get(external_id) or stored.get(external_id)
        clash = _clash(signal, known) if known else None
        if clash:
            refused[str(signal["rawData"]["weekly_row"])] = clash
        elif external_id not in this_run:
            this_run[external_id] = signal
            kept.append(signal)
    return SilverBatch(kept, refused)
