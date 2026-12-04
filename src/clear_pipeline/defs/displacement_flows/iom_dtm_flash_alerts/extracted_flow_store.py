import calendar
import hashlib
import json
import re
from datetime import UTC, date, datetime
from typing import Literal

from pydantic import BaseModel, Field

from clear_pipeline.defs.signals import lake
from clear_pipeline.providers.llm import LLMProvider

S3_PREFIX = "extracted/iom_dtm_flash_alerts_displacement_flows/"
QUARANTINE_PREFIX = "quarantine/iom_dtm_flash_alerts_displacement_flows/"
_MANIFEST = "_logic_version.json"
_DATE = re.compile(r"(\d{4})(?:-(\d{2})(?:-(\d{2}))?)?")
SYSTEM_PROMPT = (
    "You read one IOM DTM flash alert and list every displacement flow it states, in the order stated,"
    " following the field descriptions. A past figure given only for comparison, such as \"up from Y recorded on"
    " <date>\", is not a flow. Return an empty list when it states none."
)
USER_PROMPT = "{title}\n\n{text}"
MAX_TOKENS = 8192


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
    start: str | None = Field(None, description=(
        "Start of the period figure covers, as YYYY-MM-DD, YYYY-MM or YYYY: from quote, else from where the flash alert"
        " states the period of these same movements; null when it states none."))
    end: str | None = Field(None, description="End of that period, same format and sources as start; null when not stated.")
    parent: int | None = Field(None, description=(
        "Position (1-based) of an earlier flow in this list that this figure is a part of, split out by origins,"
        " destinations, gender or age_group; else null. List a part only when it has such a split."))
    gender: Literal["M", "F", "Both"] | None = Field(
        None, description="Who figure counts by sex as written: M (men/boys), F (women/girls), Both (stated as both); null when not stated.")
    age_group: Literal["<5", "5-17", "18-59", "60+"] | None = Field(
        None, description="The age band figure counts, when written as one of these bands; null when not stated.")


def stated_range(value: str) -> tuple[date, date, Literal["Day", "Month", "Year"]]:
    """First and last day a stated `start` or `end` can mean, and its accuracy; raises ValueError when malformed."""
    m = _DATE.fullmatch(value)
    if m is None:
        raise ValueError(value)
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
    country_name_raw: str
    title: str


def _logic(model: str) -> dict:
    return {
        "model": model, "system_prompt": SYSTEM_PROMPT, "user_prompt": USER_PROMPT,
        "answer_schema": ExtractedFlowList.model_json_schema(), "max_tokens": MAX_TOKENS,
    }


def _logic_version(model: str) -> str:
    return hashlib.sha256(json.dumps(_logic(model), sort_keys=True).encode()).hexdigest()[:12]


def ask(llm: LLMProvider, *, title: str, text: str) -> tuple[ExtractedFlowList, str]:
    """The flows `llm` reads in one flash alert, and the model that answered."""
    extracted = llm.complete_structured(
        system=SYSTEM_PROMPT, user=USER_PROMPT.format(title=title, text=text), schema=ExtractedFlowList,
        max_tokens=MAX_TOKENS,
    )
    # Read after the call: a fallback provider reports the model that served the last call.
    return extracted, llm.model


def save(s3, bucket: str, saved: SavedExtractedFlowList) -> str:
    """Write `saved` in the folder of its model's logic version, with that folder's manifest
    if missing; return the folder name."""
    version = _logic_version(saved.model)
    manifest = f"{S3_PREFIX}{version}/{_MANIFEST}"
    if lake.read_json(s3, bucket, manifest) is None:
        lake.write_json(s3, bucket, manifest, {**_logic(saved.model), "created_at": datetime.now(UTC).isoformat()})
    lake.write_json(s3, bucket, f"{S3_PREFIX}{version}/{saved.external_id}.json", saved.model_dump())
    return version


def quarantine(s3, bucket: str, saved: SavedExtractedFlowList, reason: str) -> None:
    """Write a rejected `saved` and its `reason` in the quarantine folder of its model's logic version."""
    key = f"{QUARANTINE_PREFIX}{_logic_version(saved.model)}/{saved.external_id}.json"
    lake.write_json(s3, bucket, key, {**saved.model_dump(), "reason": reason})


def get_valid_extracted_ids(s3, bucket: str, primary_model: str) -> set[str]:
    """Ids of the flash alerts with a valid answer under `primary_model`'s current logic version."""
    prefix = f"{S3_PREFIX}{_logic_version(primary_model)}/"
    return {
        k.removeprefix(prefix).removesuffix(".json")
        for k in lake.list_keys(s3, bucket, prefix)
        if k.endswith(".json") and not k.endswith(_MANIFEST)
    }


def read_all(s3, bucket: str, primary_model: str) -> list[tuple[SavedExtractedFlowList, str, bool]]:
    """Every saved file of every logic version, each with that version and whether it is
    `primary_model`'s current one."""
    latest = _logic_version(primary_model)
    keys = [k for k in lake.list_keys(s3, bucket, S3_PREFIX) if k.endswith(".json") and not k.endswith(_MANIFEST)]
    return [
        (SavedExtractedFlowList.model_validate(lake.read_json(s3, bucket, k)), version, version == latest)
        for k in keys
        for version in [k.split("/")[-2]]
    ]
