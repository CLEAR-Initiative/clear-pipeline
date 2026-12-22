import hashlib
import json
import logging
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from email import policy
from email.parser import BytesParser
from typing import Annotated, Literal, cast

from pydantic import BaseModel, Field, StringConstraints

from clear_pipeline.providers.classify import (
    SignalClassification,
    code_to_level1_map,
    code_to_level2_map,
    code_to_level3_map,
)
from clear_pipeline.providers import mailbox_source
from clear_pipeline.providers.location import Country
from clear_pipeline.providers.mailbox_source import Email, squash
from clear_pipeline.providers.signal import signal_dates
from clear_pipeline.providers.prompts.inso_email import EMAIL_PROMPT_VERSION, EMAIL_SYSTEM_PROMPT

logger = logging.getLogger(__name__)

ID_PREFIX = "inso:"

__all__ = [
    "EMAIL_PROMPT_VERSION",
    "EmailAnswer",
    "Incident",
    "InsoParseError",
    "InsoReport",
    "build_inso_signal_inputs",
    "build_signal_content_update",
    "casualties",
    "classify_record",
    "content_hash",
    "drop_unproved_counts",
    "event_code",
    "group_member",
    "other_message_ids",
    "parse",
    "read_email",
    "resolve_group",
    "serial_prefix",
]

_REPORTS_AND_ALERTS = ("REPORT", "REPORT_CORRECTION", "ALERT", "ALERT_UPDATE")

_YEAR_ROLLBACK_SLACK = timedelta(days=7)
_PROMPT_LEVEL3 = {"other political violence": "po", "other": "ot"}
_NUMBER_WORDS = {
    "a": 1, "an": 1, "another": 1, "une": 1,
    **{word: n for words in (
        "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen "
        "seventeen eighteen nineteen twenty",
        "un deux trois quatre cinq six sept huit neuf dix onze douze treize quatorze quinze seize",
    ) for n, word in enumerate(words.split(), start=1)},
    **{word: n for words in (
        "twenty thirty forty fifty sixty seventy eighty ninety",
        "vingt trente quarante cinquante soixante",
    ) for n, word in zip(range(20, 100, 10), words.split(), strict=False)},
    "vingts": 20, "hundred": 100, "cent": 100, "cents": 100, "thousand": 1000, "mille": 1000,
}
_NUMBER_FILLERS = {"and", "et", "autre", "autres"}
_THOUSANDS = re.compile(r"(?<=\d)[ ,.](?=\d{3}(?!\d))")
_NONE_STATED = re.compile(
    r"\b(?:no|none|nobody|neither|nor|without|zero|unharmed|zéro|aucune?|personne|sans|ni|indemnes?)\b",
)
_ARTICLES = frozenset({"a", "an", "un", "une"})
_CASUALTY_TERMS = {
    "killed": re.compile(
        r"(?<!\w)(?:kill(?:ed|s|ing)?|dead|deaths?|died|fatalit(?:y|ies)|tu(?:[ée]e?s?|ant)|morts?|d[ée]c[èe]s"
        r"|d[ée]c[ée]d[ée]e?s?)(?!\w)",
    ),
    "injured": re.compile(
        r"(?<!\w)(?:injur(?:ed|es|ing|y|ies)|wound(?:ed|s|ing)?|hurt|bless(?:[ée]e?s?|ant|ures?))(?!\w)",
    ),
    "both": re.compile(r"(?<!\w)(?:casualt(?:y|ies)|victimes?)(?!\w)"),
}
_SENTENCE_END = re.compile(r"(?<=[.!?;])\s+")
_CLAUSE_BREAK = re.compile(r"(?<!\w)(?:and|et)(?!\w)")
_INITIAL_REPORT = re.compile(r"^(?:initial report|rapport initial)\s*:?\s*$", re.IGNORECASE | re.MULTILINE)
_CORRECTION_SUFFIX = "-C"
_SUPERSEDED_TYPES = ("REPORT", "REPORT_CORRECTION")
KEEP = "keep"
RETRACT = "retract"


class InsoParseError(ValueError):
    ...


@dataclass(frozen=True)
class InsoReport(Email):
    excel_files: tuple[bytes, ...] = ()

    @property
    def sent_on(self) -> date:
        return self.sent_at.date()


class Incident(BaseModel):
    start_day: int | None = Field(None, description="Day of month the incident happened or began; null if not stated.")
    start_month: int | None = Field(None, description="Month (1-12) the incident happened or began; null if not stated.")
    end_day: int | None = Field(None, description="Last day of an incident stated to span several days; else null.")
    end_month: int | None = Field(None, description="Month (1-12) of end_day, or of a stated end month; else null.")
    admin1: str | None = Field(None, description="State / province, bare name (no \"State\"); null if not stated.")
    locality: str | None = Field(None, description="Locality (district / admin-2), bare name (no \"locality\"); null if not stated.")
    place: str | None = Field(None, description="Most precise named place (town, village, camp), bare name; null if none is named.")
    event_actors: list[str] = Field(default_factory=list, description="Perpetrators / parties, as written; UNKNOWN if unidentified.")
    killed: int | None = Field(None, ge=0, description="People killed. 0 if the text says none; null if unspecified.")
    injured: int | None = Field(None, ge=0, description="People injured. 0 if the text says none; null if unspecified.")
    killed_words: str = Field("", description="Only the word(s) of source_text that give killed, copied exactly; empty if killed is null.")
    injured_words: str = Field("", description="Only the word(s) of source_text that give injured, copied exactly; empty if injured is null.")
    source_text: str = Field(description="The exact sentence(s) of the email this incident was taken from.")
    title: str = Field(description="Headline: what happened, by whom, where. No date, no connective.")
    description: str = Field(description="The incident restated so it reads on its own, from its own section only.")
    rationale: str = Field("", description="One or two sentences reasoning about type, relevance and severity.")
    event_type: str = Field(description="Exactly one label from <event_type_taxonomy>.")
    relevance: Literal["RELEVANT", "NOT_RELEVANT"]
    severity: int | None = Field(None, ge=1, le=5, description="1 to 5; null only when the text gives no basis for a score.")


class EmailAnswer(BaseModel):
    email_type: Literal[
        "REPORT", "REPORT_CORRECTION", "ALERT", "ALERT_UPDATE", "WEEKLY_LIST", "MONTHLY_REPORT", "OTHER",
    ]
    serial: Annotated[str, StringConstraints(strip_whitespace=True)] = Field(
        "", description="The report's reference, copied exactly, suffix included; empty if absent.",
    )
    country: str = Field("", description="The country named in Location, or the one a monthly report covers, as written; empty if absent.")
    country_in_english: str = Field("", description="The English name of that country; empty if absent.")
    report_date: date | None = Field(None, description="The date in \"Date & Time\"; null if it is missing or incomplete.")
    incidents: list[Incident] = Field(default_factory=list)
    analysis_text: str | None = Field(None, description="The Analysis and Advice sections, or the text of a monthly report, copied exactly; null if absent.")


def parse(raw: bytes) -> InsoReport:
    try:
        email = mailbox_source.parse(raw)
    except mailbox_source.EmailError as e:
        raise InsoParseError(str(e)) from e
    msg = BytesParser(policy=policy.default).parsebytes(raw)
    return InsoReport(
        message_id=email.message_id,
        subject=email.subject,
        sent_at=email.sent_at,
        text=email.text,
        excel_files=tuple(
            cast("bytes", part.get_payload(decode=True)) for part in msg.walk()
            if (part.get_filename() or "").lower().endswith(".xlsx")
        ),
    )


def read_email(report: InsoReport) -> EmailAnswer:
    answer = mailbox_source.read_answer(
        report,
        system=EMAIL_SYSTEM_PROMPT,
        schema=EmailAnswer,
        max_tokens=8192,
        cache_key=EMAIL_PROMPT_VERSION,
        check=_check_answer,
    )
    incidents = [
        drop_unproved_counts(incident, incident.source_text, f"{answer.serial} incident {ordinal}")
        for ordinal, incident in enumerate(answer.incidents, start=1)
    ]
    return answer.model_copy(update={"incidents": incidents})


def _states(text: str, quote: str) -> bool:
    return bool(quote) and re.search(rf"(?<!\w){re.escape(quote)}(?!\w)", text) is not None


def _check_monthly_report(report: InsoReport, answer: EmailAnswer) -> None:
    if not (answer.analysis_text or "").strip():
        raise InsoParseError("no text found in this MONTHLY_REPORT")
    if not _states(squash(f"{report.subject} {report.text}"), squash(answer.country)):
        raise InsoParseError(f"country {answer.country!r} is not the one country of this MONTHLY_REPORT")


def _check_answer(report: InsoReport, answer: EmailAnswer) -> None:
    if answer.email_type == "WEEKLY_LIST":
        return None
    if answer.email_type == "MONTHLY_REPORT":
        return _check_monthly_report(report, answer)
    if answer.email_type not in _REPORTS_AND_ALERTS:
        raise InsoParseError(f"email type {answer.email_type} is not a report, an alert or a monthly report")
    if not answer.incidents:
        raise InsoParseError(f"no incident found in this {answer.email_type}")
    text = squash(report.text)
    serial = squash(answer.serial)
    full_reference = rf"(?<![A-Z\d/-]){re.escape(serial)}(?!\w)"
    if not serial or not re.search(full_reference, text) or re.search(rf"{re.escape(serial)}[-/]", text):
        raise InsoParseError(f"serial {answer.serial!r} is not the full reference in the email")
    if not _states(text, squash(answer.country)):
        raise InsoParseError(f"country {answer.country!r} is not in the email")
    reported = _reported_on(report, answer)
    for ordinal, incident in enumerate(answer.incidents, start=1):
        try:
            _check_incident(incident, text)
            incident_dates(incident, reported, report.sent_on)
        except InsoParseError as e:
            raise InsoParseError(f"incident {ordinal}: {e}") from e


def _passages(incident: Incident) -> list[str]:
    return re.split(r"(?<=[.!?:]) ", squash(incident.source_text))


def _only_in_initial_report(report: InsoReport, incident: Incident) -> bool:
    heading = _INITIAL_REPORT.search(report.text)
    if heading is None:
        return False
    before = squash(report.text[:heading.start()])
    return not any(passage in before for passage in _passages(incident))


def _check_incident(incident: Incident, text: str) -> None:
    span = squash(incident.source_text)
    if not span or any(passage not in text for passage in _passages(incident)):
        raise InsoParseError("source_text is not verbatim from the email")
    event_code(incident.event_type)


def _number_in_words(tokens: list[str]) -> int:
    total = group = 0
    for word in tokens:
        if word in _NUMBER_FILLERS:
            continue
        value = _NUMBER_WORDS[word]
        if value == 1000:
            total, group = total + (group or 1) * 1000, 0
        elif value == 100:
            group = (group or 1) * 100
        elif value == 20 and group % 100 == 4:
            group += 76
        else:
            group += value
    return total + group


def _number_of(words: str) -> int | None:
    figures = re.findall(r"\d+", _THOUSANDS.sub("", words))
    if figures:
        return int(figures[0]) if len(figures) == 1 else None
    tokens = [token for token in re.split(r"[\W_]+", words.casefold()) if token]
    runs: list[list[str]] = []
    run: list[str] = []
    for token in tokens:
        if (token in _NUMBER_WORDS and (token not in _ARTICLES or run)) or (token in _NUMBER_FILLERS and run):
            run.append(token)
        elif run:
            runs.append(run)
            run = []
    if run:
        runs.append(run)
    if len(runs) == 1:
        return _number_in_words(runs[0])
    if runs:
        return None
    if tokens and all(token in _ARTICLES | _NUMBER_FILLERS for token in tokens) and len(_ARTICLES & set(tokens)) == 1:
        return 1
    return 0 if _NONE_STATED.search(words.casefold()) else None


def _closest_term(sentence: str, start: int, end: int, count: int) -> str | None:
    distances: dict[str, int] = {}
    for field, pattern in _CASUALTY_TERMS.items():
        if field == "both" and count != 0:
            continue
        for term in pattern.finditer(sentence):
            distance = max(term.start() - end, start - term.end(), 0)
            distances[field] = min(distance, distances.get(field, distance))
    if not distances:
        return None
    closest = [field for field, distance in distances.items() if distance == min(distances.values())]
    return closest[0] if len(closest) == 1 else None


def _clause(sentence: str, quote: re.Match[str]) -> tuple[str, int, int]:
    start = max((b.end() for b in _CLAUSE_BREAK.finditer(sentence, 0, quote.start())), default=0)
    after = _CLAUSE_BREAK.search(sentence, quote.end())
    end = after.start() if after else len(sentence)
    return sentence[start:end], quote.start() - start, quote.end() - start


def _check_count(name: str, count: int | None, words: str, span: str) -> None:
    if count is None:
        return
    if words and _number_of(words) == count:
        quote = re.compile(rf"(?<!\w){re.escape(words.casefold())}(?!\w)")
        for sentence in _SENTENCE_END.split(span.casefold()):
            if any(_closest_term(*_clause(sentence, m), count) in (name, "both") for m in quote.finditer(sentence)):
                return
    raise InsoParseError(f"{name} {count} is not stated by {words!r} in source_text")


def drop_unproved_counts(incident: Incident, text: str, where: str) -> Incident:
    update: dict = {}
    for name in ("killed", "injured"):
        try:
            _check_count(name, getattr(incident, name), squash(getattr(incident, f"{name}_words")), squash(text))
        except InsoParseError:
            logger.warning("[inso] %s: %s is not stated in source_text, left empty", where, name)
            update |= {name: None, f"{name}_words": ""}
    return incident.model_copy(update=update)


DateAccuracy = Literal["DAY", "MONTH"]


@dataclass(frozen=True)
class IncidentDates:
    start: date | None
    start_accuracy: DateAccuracy | None
    end: date | None
    end_accuracy: DateAccuracy | None


def _partial(day: int | None, month: int | None, year: int, which: str) -> tuple[date, DateAccuracy] | None:
    if month is None:
        if day is not None:
            raise InsoParseError(f"incident {which} day {day} has no month")
        return None
    try:
        if day is None:
            return date(year, month, 1), "MONTH"
        return date(year, month, day), "DAY"
    except ValueError as e:
        raise InsoParseError(f"impossible incident date {day}/{month}") from e


def _year_of(day: int | None, month: int | None, reported: date, sent: date) -> int:
    if month is None:
        return reported.year
    cutoff = sent + _YEAR_ROLLBACK_SLACK
    after_cutoff = (reported.year, month, 1 if day is None else day) > (cutoff.year, cutoff.month, cutoff.day)
    return reported.year - 1 if after_cutoff else reported.year


def incident_dates(incident: Incident, reported: date, sent: date) -> IncidentDates:
    start = _partial(
        incident.start_day, incident.start_month,
        _year_of(incident.start_day, incident.start_month, reported, sent), "start",
    )
    if start is None:
        end_year = _year_of(incident.end_day, incident.end_month, reported, sent)
    else:
        crosses_new_year = incident.end_month is not None and incident.end_month < start[0].month
        end_year = start[0].year + 1 if crosses_new_year else start[0].year
    end = _partial(incident.end_day, incident.end_month, end_year, "end")
    if start and end and end[0] < start[0]:
        raise InsoParseError(f"incident ends ({end[0]}) before it starts ({start[0]})")
    return IncidentDates(
        start=start[0] if start else None, start_accuracy=start[1] if start else None,
        end=end[0] if end else None, end_accuracy=end[1] if end else None,
    )


def serial_prefix(serial: str) -> str:
    return f"{ID_PREFIX}{serial}:"


def external_id(serial: str, ordinal: int) -> str:
    return f"{serial_prefix(serial)}{ordinal}"


def casualties(incident: Incident) -> dict[str, int]:
    harmed = [count for count in (incident.killed, incident.injured) if count is not None]
    return {"casualties": sum(harmed)} if harmed else {}


def _reported_on(report: InsoReport, answer: EmailAnswer) -> date:
    return min(answer.report_date or report.sent_on, report.sent_on)


def _published_at(report: InsoReport, answer: EmailAnswer) -> datetime:
    reported = _reported_on(report, answer)
    if answer.email_type == "MONTHLY_REPORT" or reported == report.sent_on:
        return report.sent_at
    return datetime.combine(reported, time.min, UTC)


def build_inso_signal_inputs(
    report: InsoReport, answer: EmailAnswer, source_id: str, country: Country,
) -> list[dict]:
    inputs = []
    sent = report.sent_on
    reported = _reported_on(report, answer)
    published = _published_at(report, answer).isoformat()
    incidents = [] if answer.email_type == "MONTHLY_REPORT" else answer.incidents
    raw_report = {
        "message_id": report.message_id,
        "subject": report.subject,
        "sent_at": report.sent_at.isoformat(),
        **answer.model_dump(mode="json", exclude={"incidents", "analysis_text"}),
    }
    for ordinal, incident in enumerate(incidents, start=1):
        if _only_in_initial_report(report, incident):
            logger.info("[inso] %s dropped: it comes from the initial report", external_id(answer.serial, ordinal))
            continue
        when = incident_dates(incident, reported, sent)
        raw_data = {
            "ordinal": ordinal,
            "incident": {
                **incident.model_dump(),
                "start_date": when.start.isoformat() if when.start else None,
                "start_date_accuracy": when.start_accuracy,
                "end_date": when.end.isoformat() if when.end else None,
                "end_date_accuracy": when.end_accuracy,
            },
            "report": raw_report,
        }
        input_data: dict = {
            "sourceId": source_id,
            "externalId": external_id(answer.serial, ordinal),
            "publishedAt": published,
            "title": incident.title,
            "description": incident.description,
            "severity": None,
            "rawData": raw_data,
            "contentHash": content_hash(raw_data),
            "countryIds": [country.location_id],
            "_envelope": {"occurrence": True, "analysis": False},
            **signal_dates(
                when.start, when.end, start_accuracy=when.start_accuracy, end_accuracy=when.end_accuracy,
            ),
        }
        actors = [a for a in incident.event_actors if a != "UNKNOWN"]
        if actors:
            input_data["actors"] = actors
        inputs.append({**input_data, **casualties(incident)})
    if incidents and not inputs:
        raise InsoParseError("every incident comes from the initial report")
    analysis_text = (answer.analysis_text or "").strip()
    if analysis_text:
        subject_hash = hashlib.sha256(report.subject.encode()).hexdigest()[:8]
        reference = f"{answer.serial}:analysis" if incidents else f"monthly:{country.location_id}:{sent.isoformat()}:{subject_hash}"
        raw_data = {"report": raw_report}
        inputs.append({
            "sourceId": source_id,
            "externalId": f"{ID_PREFIX}{reference}",
            "publishedAt": published,
            "title": report.subject,
            "description": analysis_text,
            "severity": None,
            "rawData": raw_data,
            "contentHash": content_hash(raw_data),
            "countryIds": [country.location_id],
            "_envelope": {"occurrence": False, "analysis": True},
        })
    return inputs


def content_hash(raw_data: object) -> str:
    return hashlib.sha256(json.dumps(raw_data, sort_keys=True, default=str).encode()).hexdigest()


def build_signal_content_update(signal_input: dict, *, retracted: bool) -> dict:
    update = {
        key: signal_input[key]
        for key in (
            "sourceId", "externalId", "rawData", "title", "description",
            "startDate", "startDateAccuracy", "endDate", "endDateAccuracy", "countryIds", "rawS3Key",
        )
        if signal_input.get(key) is not None
    }
    return {**update, "contentHash": signal_input["contentHash"], "retracted": retracted}


def group_member(external_id: str, raw_data: dict | None) -> dict | None:
    report = (raw_data or {}).get("report") or {}
    serial = report.get("serial")
    if not serial or report.get("email_type") not in _SUPERSEDED_TYPES:
        return None
    return {
        "externalId": external_id,
        "groupKey": f"{ID_PREFIX}report:{serial.removesuffix(_CORRECTION_SUFFIX)}",
        "correction": serial.endswith(_CORRECTION_SUFFIX),
    }


def other_message_ids(stored: list[dict], message_id: str | None) -> list[str]:
    return sorted({signal["rawData"]["report"]["message_id"] for signal in stored} - {message_id})


def resolve_group(members: list[dict]) -> dict[str, str]:
    corrected = any(m["correction"] for m in members)
    return {m["externalId"]: (RETRACT if corrected and not m["correction"] else KEEP) for m in members}


def _level3_codes() -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for code, level3 in code_to_level3_map().items():
        out.setdefault(level3.strip().casefold(), []).append(code)
    return {**out, **{label: [code] for label, code in _PROMPT_LEVEL3.items()}}


def event_code(event_type: str) -> str:
    codes = _level3_codes().get(event_type.strip().casefold(), [])
    if len(codes) != 1:
        raise InsoParseError(f"level-3 type {event_type!r} maps to {codes or 'no'} taxonomy code(s)")
    return codes[0]


def classify_record(signal_input: dict) -> SignalClassification:
    if "incident" not in signal_input["rawData"]:
        return SignalClassification(disaster_types=[], relevance=0.0, severity=None, summary=signal_input["title"])
    incident = Incident.model_validate(signal_input["rawData"]["incident"])
    code = event_code(incident.event_type)
    logger.info(
        "[inso classify] %s: type=%s relevance=%s severity=%s rationale=%s",
        signal_input["externalId"], incident.event_type, incident.relevance, incident.severity, incident.rationale,
    )
    return SignalClassification(
        disaster_types=[code],
        relevance=1.0 if incident.relevance == "RELEVANT" else 0.0,
        severity=incident.severity,
        summary=signal_input["title"],
        type_level_1=code_to_level1_map().get(code),
        type_level_2=code_to_level2_map()[code],
        type_level_3=code_to_level3_map()[code],
    )
