"""Reads IOM DTM Flash Alerts from S3 and extracts the displacement flows from each one."""

import re
from dataclasses import dataclass

import dagster as dg

from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts import extracted_flow_store
from clear_pipeline.defs.displacement_flows.iom_dtm_flash_alerts.extracted_flow_store import (
    ExtractedFlowList,
    SavedExtractedFlowList,
    stated_range,
)
from clear_pipeline.defs.signals import lake
from clear_pipeline.providers.llm import get_llm_environment_variable, make_llm_provider
from clear_pipeline.providers.observability import capture_message
from clear_pipeline.signals.config import settings

S3_PREFIX = "silver/iom_dtm_flash_alerts/"
_NUMBER = re.compile(r"\d[\d,]*")
_PERCENT = re.compile(r"(\d+(?:\.\d+)?)\s?(?:%|per ?cent)")


@dataclass(frozen=True)
class FlashAlert:
    external_id: str
    signal_id: str | None
    published_at: str
    title: str
    text: str
    country_name_raw: str

    @classmethod
    def from_dict(cls, doc: dict) -> "FlashAlert":
        return cls(
            external_id=doc["externalId"],
            signal_id=doc.get("id"),
            published_at=doc["publishedAt"],
            title=doc["title"],
            text=doc.get("description") or "",
            country_name_raw=doc["rawData"]["field_country1"],
        )


def load_flash_alerts(s3, bucket: str) -> list[FlashAlert]:
    keys = [k for k in lake.list_keys(s3, bucket, S3_PREFIX) if k.endswith(".json")]
    # read_json is None only for a key deleted since the listing: it is no longer stored.
    return [FlashAlert.from_dict(doc) for k in keys if (doc := lake.read_json(s3, bucket, k)) is not None]


class ExtractedFlowError(ValueError):
    pass


def keep_counted_flows(extracted: ExtractedFlowList) -> ExtractedFlowList:
    """The flows with a figure or a percentage; a flow with both keeps only its figure."""
    kept = {pos: f for pos, f in enumerate(extracted.flows, 1) if f.figure is not None or f.percentage is not None}
    # Old position → new position, so parents still point at the same flow
    new_pos = {old: new for new, old in enumerate(kept, 1)}
    return ExtractedFlowList(flows=[
        f.model_copy(update={"percentage": None if f.figure is not None else f.percentage, "parent": new_pos.get(f.parent)})
        for f in kept.values()])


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
            start = stated_range(f.start) if f.start else None
            end = stated_range(f.end) if f.end else None
        except ValueError as e:
            raise ExtractedFlowError(f"flow {pos}: malformed date {e}") from None
        if start and end and start[0] > end[1]:
            raise ExtractedFlowError(f"flow {pos}: start {f.start} is after end {f.end}")


@dg.asset(group_name="displacement_flows", deps=["iom_dtm_flash_alerts_silver"])
def iom_dtm_flash_alerts_displacement_flows_extracted(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """The LLM's checked answer for every IOM DTM flash alert, saved under the current logic version."""
    s3 = lake.s3_client()
    llm = make_llm_provider("extraction")
    alerts = load_flash_alerts(s3, settings.s3_bucket)
    primary = get_llm_environment_variable("extraction", "MODEL", required=True)
    assert primary is not None  # narrow for type-checkers: required=True raises instead
    valid_ids = extracted_flow_store.get_valid_extracted_ids(s3, settings.s3_bucket, primary)
    versions = set()
    quarantined: list[str] = []
    for alert in [a for a in alerts if a.external_id not in valid_ids]:
        extracted, model = extracted_flow_store.ask(llm, title=alert.title, text=alert.text)
        extracted = keep_counted_flows(extracted)
        saved = SavedExtractedFlowList(
            external_id=alert.external_id, signal_id=alert.signal_id, published_at=alert.published_at,
            model=model, country_name_raw=alert.country_name_raw, title=alert.title, flows=extracted.flows,
        )
        try:
            check_extracted_flows(alert, extracted)
        except ExtractedFlowError as e:
            extracted_flow_store.quarantine(s3, settings.s3_bucket, saved, str(e))
            context.log.warning("quarantined the answer for flash alert %s: %s", alert.external_id, e)
            quarantined.append(f"{alert.external_id}: {e}")
            continue
        versions.add(extracted_flow_store.save(s3, settings.s3_bucket, saved))
    if quarantined:
        # The run id in the fingerprint opens a new GlitchTip issue per run, so no run's quarantine goes unnoticed.
        capture_message(
            f"{len(quarantined)} flash alert answers quarantined:\n" + "\n".join(quarantined), level="error",
            fingerprint=["displacement_flows_quarantine", context.run.run_id],
        )
    return dg.MaterializeResult(metadata={"flash_alerts": len(alerts), "logic_versions": ", ".join(sorted(versions))})
