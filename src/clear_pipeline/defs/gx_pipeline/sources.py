from __future__ import annotations

import hashlib
import json
from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, ClassVar, NoReturn, Protocol, runtime_checkable

import dagster as dg
from pydantic import ValidationError

from clear_pipeline.providers import (
    acled,
    darfur24,
    dataminr,
    idmc,
    inso,
    iom_dtm_flash_alerts,
    iom_dtm_newsletter,
    location,
    mailbox_source,
    newsletter_mailbox,
    sudan_witness,
)
from clear_pipeline.providers.clear_api import (
    get_locations_by_level,
    get_source_id_by_name,
)
from clear_pipeline.defs.gx_pipeline import iceberg_signals, inso_weekly, mailbox_files, pdf_styles
from clear_pipeline.defs.signals import placement
from clear_pipeline.defs.gx_pipeline.reliefweb_source import ReliefWebGXSource
from clear_pipeline.defs.gx_pipeline.silver_batch import SilverBatch
from clear_pipeline.providers.classify import SignalClassification
from clear_pipeline.providers.llm import EmptyResponseError, TruncatedResponseError, UnusableResponseError
from clear_pipeline.providers.observability import capture_message
from clear_pipeline.providers.prompts.inso_email import NARRATIVE_PROMPT_VERSION
from clear_pipeline.providers.signal import GroupMember, SignalContentUpdate, build_signal_input
from clear_pipeline.signals.config import settings

_UNREADABLE_ANSWER = (EmptyResponseError, TruncatedResponseError, UnusableResponseError, ValidationError)


class Quarantined(Exception):
    ...


@contextmanager
def _unusable_answer_quarantined(source_error: type[Exception]) -> Iterator[None]:
    try:
        yield
    except (source_error, *_UNREADABLE_ANSWER) as e:
        raise Quarantined(f"extraction: {e}") from e


def _sender_set(csv: str) -> set[str]:
    return {s.strip().lower() for s in csv.split(",") if s.strip()}


@runtime_checkable
class GXSource(Protocol):
    @property
    def source(self) -> str:
        ...

    def poll(self, since: datetime | None) -> list[Any]:
        ...

    @property
    def id_prefix(self) -> str:
        ...

    def external_id(self, record: Any) -> str:
        ...

    def published_at(self, record: Any) -> str:
        ...

    def raw_bytes(self, record: Any) -> bytes:
        ...

    def parse(self, raw: bytes) -> Any:
        ...

    def api_source_id(self) -> str:
        ...

    def last_synced(self) -> datetime | None:
        ...

    def set_watermark(self, ts: datetime) -> None:
        ...

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        ...

    def mark_seen(self, external_id: str) -> None:
        ...


@runtime_checkable
class Supersedes[M: GroupMember](Protocol):
    def group_member(self, external_id: str, raw_data: dict | None) -> M | None:
        ...

    def resolve_group(self, members: list[M]) -> set[str]:
        ...


@runtime_checkable
class UpdatesContent(Protocol):
    content_update: ClassVar[SignalContentUpdate]


@dataclass(frozen=True)
class DataminrGXSource:
    id_prefix = dataminr.ID_PREFIX

    places_from_source_point: ClassVar[bool] = True
    poll_interval_minutes: ClassVar[int] = settings.dataminr_poll_interval_minutes
    poll_default_status: ClassVar[dg.DefaultSensorStatus] = dg.DefaultSensorStatus.STOPPED

    @property
    def source(self) -> str:
        return settings.dataminr_source_name

    def placement_locale(self, signal_input: dict) -> tuple[str | None, str | None]:
        si = signal_input or {}
        return placement.country_at(si.get("lat"), si.get("lng")) or (None, None)

    def placement_source_point(self, signal_input: dict) -> tuple[float, float] | None:
        si = signal_input or {}
        lat = si.get("lat")
        lng = si.get("lng")
        if lat is None or lng is None:
            return None
        loc = (si.get("rawData") or {}).get("estimatedEventLocation") or {}
        radius = loc.get("probabilityRadius")
        if radius is None:
            return None
        try:
            radius = float(radius)
        except (TypeError, ValueError):
            return None
        if radius > settings.dataminr_trusted_radius_km:
            return None
        try:
            return float(lat), float(lng)
        except (TypeError, ValueError):
            return None

    def poll(self, since: datetime | None) -> list[Any]:
        return dataminr.fetch_signals(since=since)

    def external_id(self, record: Any) -> str:
        return record.alertId

    def published_at(self, record: Any) -> str:
        return record.alertTimestamp

    def raw_bytes(self, record: Any) -> bytes:
        return record.model_dump_json().encode("utf-8")

    def parse(self, raw: bytes) -> Any:
        return dataminr.DataminrSignal.model_validate_json(raw)

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.dataminr_source_name)

    def last_synced(self) -> datetime | None:
        return dataminr.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        dataminr.set_last_synced(ts)

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        return build_signal_input(record, source_id, promote=False)

    def mark_seen(self, external_id: str) -> None:
        dataminr.mark_seen(external_id)


@dataclass(frozen=True)
class ACLEDGXSource:
    id_prefix = acled.ID_PREFIX

    places_from_source_point: ClassVar[bool] = True
    poll_interval_minutes: ClassVar[int] = settings.acled_poll_interval_minutes
    poll_default_status: ClassVar[dg.DefaultSensorStatus] = dg.DefaultSensorStatus.STOPPED

    @property
    def source(self) -> str:
        return settings.acled_source_name

    def poll(self, since: datetime | None) -> list[Any]:
        return acled.fetch_acled_events(since=since)

    def external_id(self, record: Any) -> str:
        return record["acled_id"]

    def published_at(self, record: Any) -> str:
        return record.get("event_date") or ""

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record).encode("utf-8")

    def parse(self, raw: bytes) -> Any:
        return json.loads(raw)

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.acled_source_name)

    def last_synced(self) -> datetime | None:
        return acled.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        acled.set_last_synced(ts)

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        return acled.build_acled_signal_input(record, source_id, promote=False)

    def placement_locale(self, signal_input: dict) -> tuple[str | None, str | None]:
        raw = (signal_input or {}).get("rawData") or {}
        return (raw.get("country") or None), None

    def placement_source_point(self, signal_input: dict) -> tuple[float, float] | None:
        raw = (signal_input or {}).get("rawData") or {}
        raw_precision = raw.get("geo_precision")
        if raw_precision is None:
            return None
        try:
            precision = int(raw_precision)
        except (TypeError, ValueError):
            return None
        if precision > settings.acled_trusted_geo_precision:
            return None
        lat = (signal_input or {}).get("lat")
        lng = (signal_input or {}).get("lng")
        if lat is None or lng is None:
            return None
        try:
            return float(lat), float(lng)
        except (TypeError, ValueError):
            return None

    def mark_seen(self, external_id: str) -> None:
        acled.mark_seen(external_id)


@dataclass
class Darfur24GXSource:
    _location_id: str | None = None

    id_prefix = darfur24.ID_PREFIX

    places_from_text: ClassVar[bool] = True
    placement_country: ClassVar[str] = settings.darfur24_default_country
    placement_country_code: ClassVar[str] = settings.darfur24_country_code
    poll_interval_minutes: ClassVar[int] = settings.darfur24_poll_interval_minutes
    poll_default_status: ClassVar[dg.DefaultSensorStatus] = dg.DefaultSensorStatus.STOPPED

    @property
    def source(self) -> str:
        return settings.darfur24_source_name

    def poll(self, since: datetime | None) -> list[Any]:
        return darfur24.fetch_darfur24_articles()

    def external_id(self, record: Any) -> str:
        return record["darfur24_id"]

    def published_at(self, record: Any) -> str:
        return record.get("published_at") or ""

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record).encode("utf-8")

    def parse(self, raw: bytes) -> Any:
        return json.loads(raw)

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.darfur24_source_name)

    def last_synced(self) -> datetime | None:
        return darfur24.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        darfur24.set_last_synced(ts)

    def _resolve_location_id(self) -> str | None:
        if self._location_id is None:
            for loc in get_locations_by_level(0):
                if loc["name"] == settings.darfur24_default_country:
                    self._location_id = loc["id"]
                    break
        return self._location_id

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        return darfur24.build_darfur24_signal_input(record, source_id, self._resolve_location_id())

    def placement_text(self, signal_input: dict) -> str | None:
        return darfur24.article_text({"raw": (signal_input or {}).get("rawData")})

    def mark_seen(self, external_id: str) -> None:
        darfur24.mark_seen(external_id)


@dataclass(frozen=True)
class IDMCGXSource(Supersedes[idmc.IdmcGroupMember], UpdatesContent):
    poll_interval_minutes: int = settings.idmc_poll_interval_minutes

    id_prefix = idmc.ID_PREFIX
    content_update: ClassVar[SignalContentUpdate] = idmc.CONTENT_UPDATE

    @property
    def source(self) -> str:
        return settings.idmc_source_name

    def poll(self, since: datetime | None) -> list[Any]:
        return idmc.fetch_idu_records(since=since)

    def external_id(self, record: Any) -> str:
        return record["idu_id"]

    def published_at(self, record: Any) -> str:
        return record.get("created_at") or ""

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record).encode("utf-8")

    def replay_record(self, raw: bytes, meta: dict) -> Any:
        return json.loads(raw)

    def parse(self, raw: bytes) -> Any:
        return json.loads(raw)

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.idmc_source_name)

    def quarantine_reason(self, record: Any) -> str | None:
        return None

    def last_synced(self) -> datetime | None:
        return idmc.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        idmc.set_last_synced(ts)

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        return idmc.build_idmc_signal_input(record, source_id, promote=False)

    def mark_seen(self, external_id: str) -> None:
        pass

    def content_hash(self, record: Any) -> str:
        return record["content_hash"]

    def group_member(self, external_id: str, raw_data: dict | None) -> idmc.IdmcGroupMember | None:
        return idmc.group_member(external_id, raw_data)

    def resolve_group(self, members: list[idmc.IdmcGroupMember]) -> set[str]:
        return idmc.resolve_group(members)


@dataclass(frozen=True)
class SudanWitnessGXSource(UpdatesContent):
    poll_interval_minutes: int = settings.sudan_witness_poll_interval_minutes

    id_prefix = sudan_witness.ID_PREFIX
    content_update: ClassVar[SignalContentUpdate] = idmc.CONTENT_UPDATE

    resolves_district = False

    @property
    def source(self) -> str:
        return settings.sudan_witness_source_name

    def poll(self, since: datetime | None) -> list[Any]:
        return sudan_witness.fetch_sudan_witness_records(since=since)

    def external_id(self, record: Any) -> str:
        return record["suw_id"]

    def published_at(self, record: Any) -> str:
        return record["published_at"]

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record, ensure_ascii=False).encode("utf-8")

    def parse(self, raw: bytes) -> Any:
        return json.loads(raw)

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.sudan_witness_source_name)

    def last_synced(self) -> datetime | None:
        return sudan_witness.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        sudan_witness.set_last_synced(ts)

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        return sudan_witness.build_sudan_witness_signal_input(record, source_id)

    def mark_seen(self, external_id: str) -> None:
        pass

    def content_hash(self, record: Any) -> str:
        return record["content_hash"]


@dataclass
class IOMDTMFlashAlertsGXSource(UpdatesContent):
    poll_interval_minutes: int = settings.iom_dtm_flash_alerts_poll_interval_minutes
    _location_ids: dict[str, str | None] = field(default_factory=dict, repr=False)

    id_prefix = iom_dtm_flash_alerts.ID_PREFIX
    content_update: ClassVar[SignalContentUpdate] = iom_dtm_flash_alerts.CONTENT_UPDATE

    @property
    def source(self) -> str:
        return settings.iom_dtm_flash_alerts_source_name

    def poll(self, since: datetime | None) -> list[Any]:
        return iom_dtm_flash_alerts.fetch_iom_dtm_flash_alerts(since=since)

    def external_id(self, record: Any) -> str:
        return record["external_id"]

    def published_at(self, record: Any) -> str:
        return record.get("field_published_date") or ""

    def raw_bytes(self, record: Any) -> bytes:
        return json.dumps(record["raw"]).encode("utf-8")

    def parse(self, raw: bytes) -> Any:
        record = iom_dtm_flash_alerts.parse_record(json.loads(raw))
        if record is None:
            raise ValueError("DTM Flash Alert blob has no parseable external id")
        return record

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.iom_dtm_flash_alerts_source_name)

    def last_synced(self) -> datetime | None:
        return iom_dtm_flash_alerts.get_last_synced()

    def set_watermark(self, ts: datetime) -> None:
        iom_dtm_flash_alerts.set_last_synced(ts)

    def _resolve_location_id(self, country_name: str) -> str | None:
        if country_name not in self._location_ids:
            self._location_ids[country_name] = next(
                (loc["id"] for loc in get_locations_by_level(0) if loc["name"] == country_name),
                None,
            )
        return self._location_ids[country_name]

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        return iom_dtm_flash_alerts.build_iom_dtm_flash_alert_signal_input(
            record, source_id, self._resolve_location_id(record["field_country1"])
        )

    def mark_seen(self, external_id: str) -> None:
        pass

    def content_hash(self, record: Any) -> str:
        return record["content_hash"]


@dataclass
class MailboxGXSource(ABC):
    raw_format: ClassVar[tuple[str, str]] = ("eml", "message/rfc822")
    pdf_iso3: ClassVar[str]
    pdf_image_hosts: ClassVar[frozenset[str]] = frozenset()
    pdf_style: ClassVar[str] = ""
    poll_default_status: ClassVar[dg.DefaultSensorStatus] = dg.DefaultSensorStatus.STOPPED
    _pending_cursor: tuple[int, int] | None = field(default=None, init=False, repr=False)
    _countries: list[dict] | None = field(default=None, init=False, repr=False)

    @property
    @abstractmethod
    def id_prefix(self) -> str: ...

    @property
    @abstractmethod
    def source(self) -> str: ...

    @property
    @abstractmethod
    def folder(self) -> str: ...

    @property
    @abstractmethod
    def allowed_senders(self) -> set[str]: ...

    @property
    @abstractmethod
    def require_dkim(self) -> bool: ...

    @abstractmethod
    def published_at(self, record: Any) -> str: ...

    @abstractmethod
    def parse(self, raw: bytes) -> Any: ...

    @abstractmethod
    def api_source_id(self) -> str: ...

    def poll(self, since: datetime | None) -> list[Any]:
        self._pending_cursor = None
        newsletter_mailbox.stage_cursor(self.source, None)
        validity, last_uid = newsletter_mailbox.get_cursor(self.source)
        folder = self.folder
        batch = newsletter_mailbox.fetch_after(folder, validity, last_uid)
        fetched_at = datetime.now(UTC).isoformat()
        if batch.messages:
            self._pending_cursor = (batch.uidvalidity, max(uid for uid, _ in batch.messages))
        elif batch.uidvalidity != validity:
            self._pending_cursor = (batch.uidvalidity, 0)
        return [
            {"uid": uid, "uidvalidity": batch.uidvalidity, "folder": folder, "fetched_at": fetched_at, "raw": raw}
            for uid, raw in batch.messages
        ]

    def external_id(self, record: Any) -> str:
        return hashlib.sha256(record["raw"]).hexdigest()

    def raw_bytes(self, record: Any) -> bytes:
        return record["raw"]

    def sidecar(self, record: Any) -> dict:
        return {
            "imapUid": record["uid"],
            "uidValidity": record["uidvalidity"],
            "folder": record["folder"],
            "fetchedAt": record["fetched_at"],
            "sha256": self.external_id(record),
            "authenticationResults": newsletter_mailbox.authentication_results(record["raw"]),
            "requireDkim": self.require_dkim,
        }

    def replay_record(self, raw: bytes, meta: dict) -> dict:
        return {
            "uid": meta["imapUid"],
            "uidvalidity": meta["uidValidity"],
            "folder": meta["folder"],
            "fetched_at": meta["fetchedAt"],
            "raw": raw,
        }

    def rejection_reason(self, record: Any) -> str | None:
        return newsletter_mailbox.sender_rejection(record["raw"], self.allowed_senders, require_auth=self.require_dkim)

    def files(self, record: Any) -> list[mailbox_files.MessageFile]:
        return mailbox_files.message_files(record["raw"])

    def last_synced(self) -> datetime | None:
        return None

    def set_watermark(self, ts: datetime) -> None:
        newsletter_mailbox.stage_cursor(self.source, self._pending_cursor)

    def commit_watermark(self) -> None:
        newsletter_mailbox.commit_cursor(self.source)

    def mark_seen(self, external_id: str) -> None:
        return None

    def _country(self, name: str) -> location.Country:
        if not self._countries:
            self._countries = get_locations_by_level(0)
        country = location.match_country(name, self._countries)
        if country is None:
            raise Quarantined(f"country {name!r} matches no country location")
        return country


@dataclass
class InsoGXSource(MailboxGXSource, Supersedes[inso.InsoGroupMember], UpdatesContent):
    poll_interval_minutes: int = settings.inso_poll_interval_minutes
    pdf_iso3: ClassVar[str] = "sdn"
    pdf_style: ClassVar[str] = pdf_styles.INSO
    extraction_version: str = f"{inso.EMAIL_PROMPT_VERSION}-{NARRATIVE_PROMPT_VERSION}"

    id_prefix = inso.ID_PREFIX
    content_update: ClassVar[SignalContentUpdate] = inso.CONTENT_UPDATE
    resolves_district = False

    @property
    def source(self) -> str:
        return settings.inso_source_name

    @property
    def folder(self) -> str:
        return settings.inso_imap_folder

    @property
    def allowed_senders(self) -> set[str]:
        return _sender_set(settings.inso_allowed_senders)

    @property
    def require_dkim(self) -> bool:
        return settings.inso_require_dkim

    def published_at(self, record: Any) -> str:
        try:
            return mailbox_source.sent_at(record["raw"]).isoformat()
        except mailbox_source.EmailError:
            return ""

    def parse(self, raw: bytes) -> Any:
        try:
            report = inso.parse(raw)
        except inso.InsoParseError as e:
            raise Quarantined(f"parse: {e}") from e
        if report.message_id is None:
            self._quarantine(f"email sent {report.sent_at.isoformat()} has no Message-ID", ["inso-no-message-id"])
        return report

    def api_source_id(self) -> str:
        return get_source_id_by_name(settings.inso_source_name)

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        raise NotImplementedError("INSO fans out: the factory calls to_silver_batch")

    def extract(self, record: Any) -> dict:
        with _unusable_answer_quarantined(inso.InsoParseError):
            answer = inso.read_email(record)
            if answer.email_type == "WEEKLY_LIST":
                return inso_weekly.read_narratives(inso_weekly.read_excel(record)).model_dump(mode="json")
            return answer.model_dump(mode="json")

    def resume(self, stored: dict) -> dict | None:
        if stored["email_type"] != "WEEKLY_LIST":
            return None
        weekly = inso_weekly.WeeklyList.model_validate(stored)
        return None if weekly.complete else inso_weekly.read_narratives(weekly).model_dump(mode="json")

    def to_silver_batch(
        self, record: Any, source_id: str, extraction: dict, seen: dict[str, dict],
    ) -> SilverBatch:
        if extraction["email_type"] == "WEEKLY_LIST":
            stored = iceberg_signals.signal_inputs_by_prefix(
                iceberg_signals.get_signals_table(self.source), inso_weekly.WEEKLY_ID_PREFIX,
            )
            return inso_weekly.silver_batch(
                record, inso_weekly.WeeklyList.model_validate(extraction), source_id,
                seen=seen, stored={signal["externalId"]: signal for signal in stored},
            )
        answer = inso.EmailAnswer.model_validate(extraction)
        self._refuse_serial_of_another_email(record, answer.serial)
        country = self._country(answer.country_in_english)
        try:
            return SilverBatch(inso.build_inso_signal_inputs(record, answer, source_id, country))
        except inso.InsoParseError as e:
            raise Quarantined(f"extraction: {e}") from e

    def _refuse_serial_of_another_email(self, report: inso.InsoReport, serial: str) -> None:
        stored = iceberg_signals.signal_inputs_by_prefix(
            iceberg_signals.get_signals_table(self.source), inso.serial_prefix(serial),
        )
        others = inso.other_message_ids(stored, report.message_id)
        if others:
            self._quarantine(f"serial {serial} already came in another email: {others}", ["inso-serial-reused", serial])

    def _quarantine(self, message: str, fingerprint: list[str]) -> NoReturn:
        capture_message(f"INSO email quarantined: {message}", level="warning", fingerprint=fingerprint, source="inso")
        raise Quarantined(message)

    def classify(self, row: dict) -> SignalClassification:
        return inso.classify_record(row["signalInput"])

    def group_member(self, external_id: str, raw_data: dict | None) -> inso.InsoGroupMember | None:
        return inso.group_member(external_id, raw_data)

    def resolve_group(self, members: list[inso.InsoGroupMember]) -> set[str]:
        return inso.resolve_group(members)


@dataclass
class IomDtmNewsletterGXSource(MailboxGXSource):
    poll_interval_minutes: int = settings.iom_dtm_newsletter_poll_interval_minutes
    pdf_iso3: ClassVar[str] = "sdn"
    pdf_image_hosts: ClassVar[frozenset[str]] = iom_dtm_newsletter.PDF_IMAGE_HOSTS
    pdf_style: ClassVar[str] = pdf_styles.IOM_DTM_NEWSLETTER
    extraction_version: str = iom_dtm_newsletter.NEWSLETTER_PROMPT_VERSION

    id_prefix = iom_dtm_newsletter.ID_PREFIX
    resolves_district = False

    @property
    def api_source_name(self) -> str:
        return settings.iom_dtm_newsletter_source_name

    @property
    def source(self) -> str:
        return self.api_source_name.replace("-", "_")

    @property
    def folder(self) -> str:
        return settings.iom_dtm_newsletter_imap_folder

    @property
    def allowed_senders(self) -> set[str]:
        return _sender_set(settings.iom_dtm_newsletter_allowed_senders)

    @property
    def require_dkim(self) -> bool:
        return settings.iom_dtm_newsletter_require_dkim

    def published_at(self, record: Any) -> str:
        return newsletter_mailbox.received_at(record["raw"])

    def parse(self, raw: bytes) -> Any:
        try:
            return iom_dtm_newsletter.parse(raw)
        except iom_dtm_newsletter.NewsletterError as e:
            raise Quarantined(f"parse: {e}") from e

    def api_source_id(self) -> str:
        return get_source_id_by_name(self.api_source_name)

    def to_silver_input(self, record: Any, source_id: str) -> dict:
        raise NotImplementedError("the IOM DTM newsletter reads an extraction: the factory calls to_silver_inputs")

    def extract(self, record: Any) -> dict:
        with _unusable_answer_quarantined(iom_dtm_newsletter.NewsletterError):
            return iom_dtm_newsletter.read_newsletter(record).model_dump(mode="json")

    def to_silver_inputs(self, record: Any, source_id: str, extraction: dict) -> list[dict]:
        answer = iom_dtm_newsletter.NewsletterAnswer.model_validate(extraction)
        return iom_dtm_newsletter.build_signal_inputs(record, answer, source_id, self._country(iom_dtm_newsletter.COUNTRY).location_id)


GX_SOURCES: list[GXSource] = [
    DataminrGXSource(),
    ACLEDGXSource(),
    Darfur24GXSource(),
    IDMCGXSource(),
    SudanWitnessGXSource(),
    IOMDTMFlashAlertsGXSource(),
    InsoGXSource(),
    IomDtmNewsletterGXSource(),
    ReliefWebGXSource(),
]
