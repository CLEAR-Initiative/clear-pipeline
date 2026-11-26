import calendar
import hashlib
import json
import re
from datetime import UTC, date, datetime
from typing import Literal

from pydantic import BaseModel, Field

from clear_pipeline.defs.signals import lake

S3_PREFIX = "extracted/iom_dtm_flash_alerts_displacement_flows/"
_MANIFEST = "_logic_version.json"
_DATE = re.compile(r"(\d{4})(?:-(\d{2})(?:-(\d{2}))?)?")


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


def stated_range(value: str) -> tuple[date, date, Literal["Day", "Month", "Year"]]:
    """First and last day a stated `start` or `end` can mean, and its accuracy; raises ValueError when malformed."""
    m = _DATE.fullmatch(value)
    try:
        year, month, day = int(m[1]), int(m[2] or 0), int(m[3] or 0)
        if day:
            return date(year, month, day), date(year, month, day), "Day"
        if month:
            return date(year, month, 1), date(year, month, calendar.monthrange(year, month)[1]), "Month"
        return date(year, 1, 1), date(year, 12, 31), "Year"
    except (TypeError, ValueError):
        raise ValueError(value) from None


class ExtractedFlowList(BaseModel):
    """Every displacement flow the flash alert states, in order; empty when it states none."""

    flows: list[ExtractedFlow]


class SavedExtractedFlowList(ExtractedFlowList):
    """One saved file: the flows of one flash alert and where they came from."""

    external_id: str
    signal_id: str | None
    published_at: str
    model: str


def write_metadata(s3, bucket: str, logic: dict) -> str:
    """Write the manifest of the folder named by the hash of `logic` (model, prompt, schema),
    with when it was first used, unless it exists; return the folder name."""
    version = hashlib.sha256(json.dumps(logic, sort_keys=True).encode()).hexdigest()[:12]
    key = f"{S3_PREFIX}{version}/{_MANIFEST}"
    if lake.read_json(s3, bucket, key) is None:
        lake.write_json(s3, bucket, key, {**logic, "created_at": datetime.now(UTC).isoformat()})
    return version


def save(s3, bucket: str, logic_version: str, saved: SavedExtractedFlowList) -> None:
    lake.write_json(s3, bucket, f"{S3_PREFIX}{logic_version}/{saved.external_id}.json", saved.model_dump())


def read_all(s3, bucket: str) -> list[SavedExtractedFlowList]:
    """Every saved file, of every logic version."""
    keys = [k for k in lake.list_keys(s3, bucket, S3_PREFIX) if k.endswith(".json") and not k.endswith(_MANIFEST)]
    return [SavedExtractedFlowList.model_validate(lake.read_json(s3, bucket, k)) for k in keys]
