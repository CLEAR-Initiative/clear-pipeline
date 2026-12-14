import email
import hashlib
import json
from dataclasses import dataclass
from email import policy
from email.utils import parsedate_to_datetime
from unittest.mock import ANY, patch

import dagster as dg
import pytest

from clear_pipeline.defs.gx_pipeline.factory import build_gx_source_assets
from clear_pipeline.defs.gx_pipeline.sources import IomDtmNewsletterGXSource, MailboxGXSource, Quarantined
from clear_pipeline.providers import newsletter_mailbox
from tests.test_gx_pipeline import FakeS3
from tests.test_inso_gx import SENDER, FakeFolder, _eml


@dataclass
class FakeMailboxGXSource(MailboxGXSource):
    source: str = "fake_mailbox"
    folder: str = "FAKE-TEST"
    senders: frozenset[str] = frozenset({SENDER})
    require_dkim: bool = True

    id_prefix = "fake_mailbox:"

    @property
    def allowed_senders(self) -> set[str]:
        return set(self.senders)

    def published_at(self, record) -> str:
        msg = email.message_from_bytes(record["raw"], policy=policy.default)
        return parsedate_to_datetime(msg["Date"]).isoformat()

    def parse(self, raw: bytes):
        return email.message_from_bytes(raw, policy=policy.default)

    def api_source_id(self) -> str:
        return "src-fake"

    def to_silver_input(self, record, source_id: str) -> dict:
        return {
            "sourceId": source_id,
            "externalId": f"{self.id_prefix}{record['Message-ID']}",
            "title": record["Subject"],
            "description": record["Subject"],
            "severity": 3,
            "casualties": None,
            "lat": 15.5,
            "lng": 32.5,
            "publishedAt": parsedate_to_datetime(record["Date"]).isoformat(),
            "geoparsedData": {"display_name": "Khartoum, Sudan"},
        }


class FanOutMailboxGXSource(FakeMailboxGXSource):
    def to_silver_inputs(self, record, source_id: str) -> list[dict]:
        one = self.to_silver_input(record, source_id)
        return [{**one, "externalId": f"{one['externalId']}#{n}"} for n in (1, 2)]


class OneBadIncidentMailboxGXSource(FakeMailboxGXSource):
    def to_silver_inputs(self, record, source_id: str) -> list[dict]:
        one = self.to_silver_input(record, source_id)
        return [{**one, "externalId": f"{one['externalId']}#1"}, {**one, "externalId": "no-prefix#2"}]


class Harness:
    def __init__(self, tmp_path, fake_redis):
        self.warehouse = f"file://{tmp_path / 'warehouse'}"
        self.catalog_uri = f"sqlite:///{tmp_path / 'catalog.db'}"
        self.s3 = FakeS3()
        self.redis = fake_redis
        self.folder = FakeFolder()
        self.created: list[dict] = []
        self.fail_s3_writes = False
        self.fail_raw_for: bytes | None = None
        self.fail_classify = False
        self.fetches: list[tuple] = []
        self.fail_create_for: set[str] = set()
        self.logs: list[str] = []

    def _create(self, data):
        if data["externalId"] in self.fail_create_for:
            raise RuntimeError("clear-api down")
        self.created.append(data)
        return {"id": f"sig-{len(self.created)}", **data, "generalLocation": {"id": "loc-1", "level": 2, "ancestorIds": []}}

    def _put(self, Bucket, Key, Body, **kw):
        if self.fail_s3_writes and Key.startswith("raw/"):
            raise OSError("S3 down")
        if self.fail_raw_for is not None and Body == self.fail_raw_for:
            raise OSError("S3 down")
        FakeS3.put_object(self.s3, Bucket, Key, Body, **kw)

    def _fetch_after(self, folder, uidvalidity, last_uid):
        self.fetches.append((folder, uidvalidity, last_uid))
        return self.folder.fetch_after(folder, uidvalidity, last_uid)

    def run(self, source: FakeMailboxGXSource, replay: bool = False) -> dg.ExecuteInProcessResult:
        defs_list = build_gx_source_assets(source)
        assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
        checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]
        with (
            patch.object(self.s3, "put_object", side_effect=self._put),
            patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=self.s3),
            patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", self.warehouse),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", self.catalog_uri),
            patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=self._create),
            patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as classify,
            patch.object(newsletter_mailbox, "fetch_after", side_effect=self._fetch_after),
            patch.object(newsletter_mailbox, "_redis", self.redis),
        ):
            classify.return_value.relevance = 0.9
            classify.return_value.type_level_2 = "conflict"
            classify.return_value.disaster_types = ["cv"]
            if self.fail_classify:
                classify.side_effect = RuntimeError("classifier down")
            run_config = {"ops": {f"{source.source}_bronze": {"config": {"replay": True}}}} if replay else None
            instance = dg.DagsterInstance.ephemeral()
            result = dg.materialize(assets + checks, run_config=run_config, instance=instance, raise_on_error=False)
            self.logs = [entry.user_message for entry in instance.all_logs(result.run_id)]
            return result

    def cursor(self, source: str = "fake_mailbox"):
        return self.redis.get(f"{source}:last_synced")

    def quarantine(self, source: str = "fake_mailbox") -> list[dict]:
        return [json.loads(v) for k, v in self.s3.objects.items()
                if k.startswith(f"quarantine/{source}/") and k.endswith(".meta.json")]


@pytest.fixture
def h(tmp_path, fake_redis):
    return Harness(tmp_path, fake_redis)


def test_bronze_keeps_the_email_verbatim_with_the_sources_own_provenance(h):
    h.folder.add("02_single_incident")
    h.run(FakeMailboxGXSource(require_dkim=False))

    digest = hashlib.sha256(_eml("02_single_incident")).hexdigest()
    key = f"raw/fake_mailbox/2026-10-14/{digest}.eml"
    assert h.s3.objects[key] == _eml("02_single_incident")
    assert json.loads(h.s3.objects[f"raw/fake_mailbox/2026-10-14/{digest}.meta.json"]) == {
        "imapUid": 1,
        "uidValidity": 7,
        "folder": "FAKE-TEST",
        "fetchedAt": ANY,
        "sha256": digest,
        "authenticationResults": ANY,
        "requireDkim": False,
    }


def test_a_sender_off_the_sources_allowlist_is_quarantined(h):
    h.folder.add("02_single_incident")
    result = h.run(FakeMailboxGXSource(senders=frozenset({"someone@elsewhere.example"})))

    assert not result.success
    (sidecar,) = h.quarantine()
    assert sidecar["stage"] == "bronze"
    assert "not allowlisted" in sidecar["reason"]
    assert h.created == []


def test_a_source_that_requires_dkim_quarantines_an_unauthenticated_email(h):
    h.folder.add("07_forged_sender")
    h.run(FakeMailboxGXSource(require_dkim=True))

    (sidecar,) = h.quarantine()
    assert "no Authentication-Results header" in sidecar["reason"]
    assert h.created == []


def test_a_source_that_relaxes_dkim_accepts_an_unauthenticated_email(h):
    h.folder.add("07_forged_sender")

    assert h.run(FakeMailboxGXSource(require_dkim=False)).success
    assert h.quarantine() == []
    assert len(h.created) == 1


def test_each_email_is_read_once_and_the_cursor_is_kept_under_the_sources_name(h):
    source = FakeMailboxGXSource()
    h.folder.add("02_single_incident")
    h.run(source)
    h.folder.add("01_multi_incident")
    assert h.run(source).success

    assert h.fetches[-1] == ("FAKE-TEST", 7, 1)
    assert h.cursor() == "7:2"
    assert len(h.created) == 2


def test_two_mailbox_sources_keep_separate_cursors(h):
    h.folder.add("02_single_incident")
    assert h.run(FakeMailboxGXSource(source="mailbox_a")).success
    h.folder.add("01_multi_incident")
    assert h.run(FakeMailboxGXSource(source="mailbox_b")).success

    assert h.cursor("mailbox_a") == "7:1"
    assert h.cursor("mailbox_b") == "7:2"


def test_a_uidvalidity_change_rescans_the_folder_without_duplicates(h):
    source = FakeMailboxGXSource()
    h.folder.add("01_multi_incident", "02_single_incident")
    h.run(source)
    h.folder.uidvalidity = 8

    assert h.run(source).success
    assert h.cursor() == "8:2"
    assert len(h.created) == 2


def test_the_cursor_does_not_advance_when_bronze_fails(h):
    source = FakeMailboxGXSource()
    h.folder.add("02_single_incident")
    h.fail_s3_writes = True
    h.run(source)
    assert h.cursor() is None

    h.fail_s3_writes = False
    assert h.run(source).success
    assert h.cursor() == "7:1"


def test_a_cursor_staged_by_a_failed_run_is_not_committed_by_a_later_one(h):
    source = FakeMailboxGXSource()
    h.folder.add("01_multi_incident", "02_single_incident")
    h.fail_classify = True
    assert not h.run(source).success

    h.fail_classify = False
    h.fail_raw_for = _eml("02_single_incident")
    h.run(source)
    assert h.cursor() is None

    h.fail_raw_for = None
    assert h.run(source).success
    assert h.cursor() == "7:2"


def test_a_replay_does_not_commit_a_cursor_staged_by_a_failed_run(h):
    source = FakeMailboxGXSource()
    h.folder.add("01_multi_incident", "02_single_incident")
    h.fail_classify = True
    assert not h.run(source).success

    h.fail_classify = False
    assert h.run(source, replay=True).success
    assert h.cursor() is None

    assert h.run(source).success
    assert h.fetches[-1] == h.fetches[0]
    assert h.created != []


def test_a_replay_sends_a_quarantined_email_that_now_passes_once_and_leaves_the_cursor(h):
    h.folder.add("02_single_incident")
    h.run(FakeMailboxGXSource(senders=frozenset({"someone@elsewhere.example"})))
    cursor = h.cursor()
    h.folder.add("01_multi_incident")

    assert h.run(FakeMailboxGXSource(), replay=True).success
    assert h.run(FakeMailboxGXSource(), replay=True).success

    assert [s["externalId"] for s in h.created] == [
        "fake_mailbox:<synthetic-02_single_incident@security-reports.example>"
    ]
    assert [k for k in h.s3.objects if k.startswith("quarantine/")] == []
    assert h.cursor() == cursor


def test_a_quarantined_copy_without_its_sidecar_does_not_stop_the_replay_of_the_others(h):
    h.folder.add("01_multi_incident", "02_single_incident")
    h.run(FakeMailboxGXSource(senders=frozenset({"someone@elsewhere.example"})))
    broken = hashlib.sha256(_eml("01_multi_incident")).hexdigest()
    del h.s3.objects[next(k for k in h.s3.objects if k.startswith("quarantine/") and broken in k and k.endswith(".meta.json"))]

    h.run(FakeMailboxGXSource(), replay=True)

    assert [s["externalId"] for s in h.created] == [
        "fake_mailbox:<synthetic-02_single_incident@security-reports.example>"
    ]


def test_a_replay_that_quarantines_an_email_again_logs_its_previous_reason(h):
    h.folder.add("07_forged_sender")
    h.run(FakeMailboxGXSource(senders=frozenset({"someone@elsewhere.example"})))

    h.run(FakeMailboxGXSource(require_dkim=True), replay=True)

    (sidecar,) = h.quarantine()
    assert sidecar["reason"] == "no Authentication-Results header"
    assert any("no Authentication-Results header" in line and "is not allowlisted" in line for line in h.logs)


def test_a_replayed_email_stays_quarantined_until_every_signal_from_it_is_in_clear_api(h):
    second = "fake_mailbox:<synthetic-02_single_incident@security-reports.example>#2"
    h.folder.add("02_single_incident")
    h.run(FanOutMailboxGXSource(senders=frozenset({"someone@elsewhere.example"})))

    h.fail_create_for = {second}
    h.run(FanOutMailboxGXSource(), replay=True)
    assert len(h.created) == 1
    assert len(h.quarantine()) == 1

    h.fail_create_for = set()
    assert h.run(FanOutMailboxGXSource()).success
    assert len(h.created) == 2
    assert [k for k in h.s3.objects if k.startswith("quarantine/")] == []


def test_a_replayed_email_stays_quarantined_while_one_of_its_incidents_never_reaches_gold(h):
    h.folder.add("02_single_incident")
    h.run(OneBadIncidentMailboxGXSource(senders=frozenset({"someone@elsewhere.example"})))

    h.run(OneBadIncidentMailboxGXSource(), replay=True)

    assert [s["externalId"] for s in h.created] == [
        "fake_mailbox:<synthetic-02_single_incident@security-reports.example>#1"
    ]
    assert len(h.quarantine()) == 1


def test_a_source_without_silver_hooks_gets_no_extract_asset(h):
    defs_list = build_gx_source_assets(FakeMailboxGXSource())
    names = {k.to_user_string() for d in defs_list if isinstance(d, dg.AssetsDefinition) for k in d.keys}

    assert "fake_mailbox_bronze" in names
    assert "fake_mailbox_extract" not in names


def test_the_iom_dtm_newsletter_quarantines_every_email_until_its_parser_ships():
    with pytest.raises(Quarantined, match="no parser yet"):
        IomDtmNewsletterGXSource().parse(b"")


def test_the_iom_dtm_newsletter_is_published_when_our_mailbox_received_it():
    raw = (
        b"Received: from smtp-4-9001.mail.infomaniak.ch by mda-3-0433.mail.infomaniak.ch; Thu, 10 Dec 2026 14:42:23 +0100\r\n"
        b"Received: from out41a.electric.net by smtp-4-9001.mail.infomaniak.ch; Thu, 10 Dec 2026 14:42:20 +0100 (CET)\r\n"
        b"Date: Thu, 10 Dec 2026 13:41:56 +0000\r\n\r\nbody"
    )
    record = {"raw": raw, "fetched_at": "2026-12-11T08:00:00+00:00"}
    assert IomDtmNewsletterGXSource().published_at(record) == "2026-12-10T13:42:23+00:00"


@pytest.mark.parametrize("headers", [
    b"Date: Thu, 10 Dec 2026 13:41:56 +0000\r\n",
    b"Received: by mda-3-0433.mail.infomaniak.ch\r\n",
    b"Received: by mda-3-0433.mail.infomaniak.ch; Thu, 10 Dec 2026 13:42:23 -0000\r\n",
])
def test_the_iom_dtm_newsletter_has_no_publication_date_without_a_dated_received_header(headers):
    record = {"raw": headers + b"\r\nbody", "fetched_at": "2026-12-11T08:00:00+00:00"}
    assert IomDtmNewsletterGXSource().published_at(record) == ""
