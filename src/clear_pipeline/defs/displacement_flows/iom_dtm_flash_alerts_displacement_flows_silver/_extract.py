"""Reads IOM DTM Flash Alerts from S3 and extracts the displacement flows from each one."""

import calendar
import re
from dataclasses import dataclass
from datetime import date

from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts_displacement_flows_silver.extracted_flow_store import (
    ExtractedFlowList,
)
from clear_pipeline.defs.signals import lake

S3_PREFIX = "silver/iom_dtm_flash_alerts/"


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


def load_flash_alerts(s3, bucket: str) -> list[FlashAlert]:
    keys = [k for k in lake.list_keys(s3, bucket, S3_PREFIX) if k.endswith(".json")]
    return [FlashAlert.from_dict(lake.read_json(s3, bucket, k)) for k in keys]


class ExtractedFlowError(ValueError):
    pass


_DATE = re.compile(r"(\d{4})(?:-(\d{2})(?:-(\d{2}))?)?")
_NUMBER = re.compile(r"\d[\d,]*")
_PERCENT = re.compile(r"(\d+(?:\.\d+)?)\s?(?:%|per ?cent)")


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
    text = " ".join(alert.text.split())
    for pos, f in enumerate(extracted.flows, start=1):
        quote = " ".join(f.quote.split())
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
