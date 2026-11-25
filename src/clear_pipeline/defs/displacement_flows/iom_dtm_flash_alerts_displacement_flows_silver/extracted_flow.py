import calendar
import re
from dataclasses import dataclass
from datetime import date
from typing import Literal

from pydantic import BaseModel, Field


@dataclass(frozen=True)
class FlashAlert:
    external_id: str
    signal_id: str | None
    published_at: str
    title: str
    text: str

    @classmethod
    def from_dict(cls, doc: dict) -> "FlashAlert":
        return cls(
            external_id=doc["externalId"],
            signal_id=doc.get("id"),
            published_at=doc["publishedAt"],
            title=doc["title"],
            text=doc.get("description") or "",
        )


class ExtractedFlow(BaseModel):
    """One flow as the flash alert states it. Dates, units and places are as written;
    anything not stated is left empty for code to fill."""

    quote: str = Field(description="The exact sentence(s) of the flash alert that state the figure, copied verbatim.")
    figure: int | None = Field(None, ge=0, description="The number as written in quote; null when the flow is given only as a percentage.")
    percentage: float | None = Field(None, gt=0, le=100, description="The percentage as written in quote when the flow is a share of its parent; else null.")
    unit: Literal["people", "households"] = Field(description="What figure counts. A sentence giving both people and households is two flows.")
    qualifier: Literal["approximately", "at_least", "up_to", "estimate"] | None = Field(
        None, description="The qualifier word in quote (\"approximately\", \"at least\", \"up to\", \"an estimated\"); null when none.")
    origins: list[str] = Field(default_factory=list, description="Places people left, as written; [] when not stated.")
    destinations: list[str] = Field(default_factory=list, description="Places people reached, as written; [] when not stated.")
    start: str | None = Field(None, description="Start of the period as written, as YYYY-MM-DD, YYYY-MM or YYYY; null when not stated.")
    end: str | None = Field(None, description="End of the period as written, same format as start; null when not stated.")
    parent: int | None = Field(None, description="Position (1-based) of an earlier flow in this list that this figure is a part of; else null.")


class ExtractedFlowList(BaseModel):
    """Every displacement flow the flash alert states, in order; empty when it states none."""

    flows: list[ExtractedFlow]


class ExtractedFlowError(ValueError):
    pass


_DATE = re.compile(r"(\d{4})(?:-(\d{2})(?:-(\d{2}))?)?")
_NUMBER = re.compile(r"\d[\d,]*")
_PERCENT = re.compile(r"(\d+(?:\.\d+)?)\s?(?:%|per ?cent)")


def _squash(text: str) -> str:
    return " ".join(text.split())


def _bounds(value: str) -> tuple[date, date]:
    """First and last day a stated date can mean; raises ValueError when malformed."""
    m = _DATE.fullmatch(value)
    try:
        year, month, day = int(m[1]), int(m[2] or 0), int(m[3] or 0)
        if day:
            return date(year, month, day), date(year, month, day)
        if month:
            return date(year, month, 1), date(year, month, calendar.monthrange(year, month)[1])
        return date(year, 1, 1), date(year, 12, 31)
    except (TypeError, ValueError):
        raise ValueError(value) from None


def check_extracted_flows(alert: FlashAlert, extracted: ExtractedFlowList) -> None:
    """Raise `ExtractedFlowError` when a flow's quote, figure, parent or dates don't hold
    against the flash alert's text; the message is the quarantine reason."""
    text = _squash(alert.text)
    for pos, f in enumerate(extracted.flows, start=1):
        quote = _squash(f.quote)
        if not quote or quote not in text:
            raise ExtractedFlowError(f"flow {pos}: quote is not verbatim from the flash alert")
        if (f.figure is None) == (f.percentage is None):
            raise ExtractedFlowError(f"flow {pos}: needs exactly one of figure and percentage")
        if f.figure is not None and f.figure not in {int(n.replace(",", "")) for n in _NUMBER.findall(quote)}:
            raise ExtractedFlowError(f"flow {pos}: figure {f.figure} is not in quote")
        if f.percentage is not None:
            if f.parent is None:
                raise ExtractedFlowError(f"flow {pos}: percentage without a parent")
            if f.percentage not in {float(p) for p in _PERCENT.findall(quote)}:
                raise ExtractedFlowError(f"flow {pos}: percentage {f.percentage:g} is not in quote")
        if f.parent is not None and not 1 <= f.parent < pos:
            raise ExtractedFlowError(f"flow {pos}: parent {f.parent} is not an earlier flow")
        try:
            start = _bounds(f.start) if f.start else None
            end = _bounds(f.end) if f.end else None
        except ValueError as e:
            raise ExtractedFlowError(f"flow {pos}: malformed date {e}") from None
        if start and end and start[0] > end[1]:
            raise ExtractedFlowError(f"flow {pos}: start {f.start} is after end {f.end}")
