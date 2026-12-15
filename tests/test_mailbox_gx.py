import email
import hashlib
import io
import json
from dataclasses import dataclass
from email import policy
from email.message import EmailMessage
from email.utils import parsedate_to_datetime
from unittest.mock import ANY, patch

import dagster as dg
import pytest
from PIL import Image

from clear_pipeline.defs.gx_pipeline import mailbox_files
from clear_pipeline.defs.gx_pipeline.factory import build_gx_source_assets
from clear_pipeline.defs.gx_pipeline.sources import IomDtmNewsletterGXSource, MailboxGXSource, Quarantined
from clear_pipeline.providers import newsletter_mailbox
from tests.test_gx_pipeline import FakeS3
from tests.test_inso_gx import SENDER, FakeFolder, _eml

XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
OFF_ALLOWLIST = frozenset({"someone@elsewhere.example"})


@dataclass
class FakeMailboxGXSource(MailboxGXSource):
    source: str = "fake_mailbox"
    folder: str = "FAKE-TEST"
    senders: frozenset[str] = frozenset({SENDER})
    require_dkim: bool = True
    parse_error: str | None = None

    id_prefix = "fake_mailbox:"

    @property
    def allowed_senders(self) -> set[str]:
        return set(self.senders)

    def published_at(self, record) -> str:
        msg = email.message_from_bytes(record["raw"], policy=policy.default)
        return parsedate_to_datetime(msg["Date"]).isoformat()

    def parse(self, raw: bytes):
        if self.parse_error:
            raise Quarantined(self.parse_error)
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
        self.fail_copies_of: str | None = None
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

    def _copy(self, Bucket, Key, CopySource):
        if self.fail_copies_of is not None and Key.endswith(self.fail_copies_of):
            raise OSError("S3 down")
        FakeS3.copy_object(self.s3, Bucket, Key, CopySource)

    def _fetch_after(self, folder, uidvalidity, last_uid):
        self.fetches.append((folder, uidvalidity, last_uid))
        return self.folder.fetch_after(folder, uidvalidity, last_uid)

    def run(self, source: FakeMailboxGXSource, replay: bool = False) -> dg.ExecuteInProcessResult:
        defs_list = build_gx_source_assets(source)
        assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
        checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]
        with (
            patch.object(self.s3, "put_object", side_effect=self._put),
            patch.object(self.s3, "copy_object", side_effect=self._copy),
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
                if k.startswith(f"quarantine/{source}/") and k.endswith(".meta.json") and "/files/" not in k]

    def files(self, layer: str = "raw") -> dict[str, bytes]:
        return {k: v for k, v in self.s3.objects.items() if k.startswith(f"{layer}/") and "/files/" in k}

    def stored(self) -> list[str]:
        return [json.loads(v)["filename"] for k, v in self.files().items() if k.endswith(".meta.json")]

    def bronze(self, result) -> dict:
        return self.metadata(result, "bronze")

    def metadata(self, result, stage: str) -> dict:
        (event,) = result.asset_materializations_for_node(f"fake_mailbox_{stage}")
        return {k: v.value for k, v in event.metadata.items()}

    def check(self, result, name: str) -> dg.AssetCheckEvaluation:
        (evaluation,) = [e for e in result.get_asset_check_evaluations() if e.check_name == name]
        return evaluation

    def files_check(self, result) -> tuple[bool, dg.AssetCheckSeverity, dict]:
        check = self.check(result, "files_complete")
        return check.passed, check.severity, {k: v.value for k, v in check.metadata.items()}


def _png(width: int, height: int) -> bytes:
    out = io.BytesIO()
    Image.new("RGB", (width, height), "white").save(out, "PNG")
    return out.getvalue()


def _email(html: str = "<p>report</p>", attachments=(), inline=()) -> bytes:
    msg = EmailMessage()
    msg["From"] = SENDER
    msg["Subject"] = "Synthetic report"
    msg["Date"] = "Wed, 14 Oct 2026 16:05:00 +0000"
    msg["Message-ID"] = "<synthetic-files@security-reports.example>"
    msg.set_content("report")
    msg.add_alternative(html, subtype="html")
    _plain, html_part = msg.iter_parts()
    for name, cid, data in inline:
        html_part.add_related(
            data, maintype="image", subtype="png", disposition="inline", filename=name, cid=f"<{cid}>",
        )
    for name, content_type, data in attachments:
        maintype, subtype = content_type.split("/")
        msg.add_attachment(data, maintype=maintype, subtype=subtype, filename=name)
    return msg.as_bytes()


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


def test_a_sender_off_the_sources_allowlist_is_stored_nowhere_and_turns_the_run_red(h):
    h.folder.messages = [(1, _email(attachments=[("list.xlsx", XLSX, b"PK-sheet")]))]
    result = h.run(FakeMailboxGXSource(senders=OFF_ALLOWLIST, require_dkim=False))

    digest = hashlib.sha256(h.folder.messages[0][1]).hexdigest()
    assert not result.success
    assert h.s3.objects == {}
    assert any(digest in line and f"sender {SENDER} is not allowlisted" in line for line in h.logs)
    assert h.bronze(result)["rejected"] == 1
    assert h.bronze(result)["quarantined"] == 0
    assert h.created == []


def test_a_rejected_email_does_not_hold_the_good_ones_or_the_cursor(h):
    h.folder.add("07_forged_sender", "02_single_incident")
    result = h.run(FakeMailboxGXSource(require_dkim=True))

    check = h.check(result, "quarantine_empty")
    assert not check.passed
    assert check.metadata["rejected"].value == 1
    assert check.metadata["quarantined"].value == 0
    assert len(h.created) == 1
    assert h.cursor() == "7:2"
    assert h.quarantine() == []


def test_an_attachment_is_stored_next_to_its_email_with_its_sidecar(h):
    raw = _email(attachments=[("Weekly List.XLSX", XLSX, b"PK-sheet")])
    h.folder.messages = [(1, raw)]
    result = h.run(FakeMailboxGXSource(require_dkim=False))

    email_sha, file_sha = hashlib.sha256(raw).hexdigest(), hashlib.sha256(b"PK-sheet").hexdigest()
    key = f"raw/fake_mailbox/2026-10-14/{email_sha}/files/{file_sha}"
    assert result.success
    assert set(h.files()) == {f"{key}.xlsx", f"{key}.meta.json"}
    assert h.s3.objects[f"{key}.xlsx"] == b"PK-sheet"
    assert json.loads(h.s3.objects[f"{key}.meta.json"]) == {
        "filename": "Weekly List.XLSX", "contentType": XLSX, "size": 8, "sha256": file_sha, "emailSha256": email_sha,
    }
    assert h.bronze(result)["files_stored"] == 1
    assert h.files_check(result) == (
        True, dg.AssetCheckSeverity.WARN, {"files_failed": 0, "bronze": 0, "silver": 0},
    )


def test_an_inline_image_with_information_is_stored_and_template_decoration_is_not(h):
    html = (
        '<img src="cid:logo@x" alt="INSO"><img src="cid:icon@x">'
        '<img alt="Flows &amp; sites" src="cid:map@x">'
    )
    h.folder.messages = [(1, _email(html, inline=[
        ("logo.png", "logo@x", _png(240, 112)),
        ("icon.png", "icon@x", _png(20, 20)),
        ("map.png", "map@x", _png(640, 420)),
    ]))]
    h.run(FakeMailboxGXSource(require_dkim=False))

    (meta,) = [json.loads(v) for k, v in h.files().items() if k.endswith(".meta.json")]
    assert (meta["filename"], meta["contentId"], meta["altText"]) == ("map.png", "map@x", "Flows & sites")


@pytest.mark.parametrize("image, kept", [
    pytest.param(_png(300, 300), False, id="at-the-limit"),
    pytest.param(_png(301, 20), True, id="one-side-over"),
    pytest.param(b"not an image", True, id="unreadable-size"),
])
def test_an_inline_image_is_dropped_only_when_its_longest_side_is_at_most_300_pixels(h, image, kept):
    h.folder.messages = [(1, _email(inline=[("image.png", "image@x", image)]))]
    h.run(FakeMailboxGXSource(require_dkim=False))

    assert h.stored() == (["image.png"] if kept else [])


def test_a_small_image_sent_as_an_attachment_is_stored(h):
    h.folder.messages = [(1, _email(attachments=[("photo.png", "image/png", _png(20, 20))]))]
    h.run(FakeMailboxGXSource(require_dkim=False))

    assert h.stored() == ["photo.png"]


def test_a_text_attachment_is_stored(h):
    msg = email.message_from_bytes(_email(), policy=policy.default)
    msg.add_attachment("a,b", subtype="csv", filename="figures.csv")
    h.folder.messages = [(1, msg.as_bytes())]
    h.run(FakeMailboxGXSource(require_dkim=False))

    assert h.stored() == ["figures.csv"]


def test_a_named_file_without_a_disposition_is_stored(h):
    msg = email.message_from_bytes(_email(attachments=[("map.pdf", "application/pdf", b"%PDF")]), policy=policy.default)
    (part,) = msg.iter_attachments()
    del part["Content-Disposition"]
    part.set_param("name", "map.pdf")
    h.folder.messages = [(1, msg.as_bytes())]
    h.run(FakeMailboxGXSource(require_dkim=False))

    assert h.stored() == ["map.pdf"]


def test_a_named_inline_file_is_stored_like_an_attachment(h):
    msg = email.message_from_bytes(_email(), policy=policy.default)
    msg.add_attachment(b"%PDF", maintype="application", subtype="pdf", disposition="inline", filename="map.pdf")
    raw = msg.as_bytes()
    h.folder.messages = [(1, raw)]
    result = h.run(FakeMailboxGXSource(require_dkim=False))

    (meta,) = [json.loads(v) for k, v in h.files().items() if k.endswith(".meta.json")]
    assert meta == {
        "filename": "map.pdf", "contentType": "application/pdf", "size": 4,
        "sha256": hashlib.sha256(b"%PDF").hexdigest(), "emailSha256": hashlib.sha256(raw).hexdigest(),
    }
    assert h.bronze(result)["files_stored"] == 1


def test_a_named_inline_text_part_is_not_stored(h):
    msg = email.message_from_bytes(_email(), policy=policy.default)
    msg.add_attachment("report", subtype="plain", disposition="inline", filename="body.txt")
    h.folder.messages = [(1, msg.as_bytes())]
    h.run(FakeMailboxGXSource(require_dkim=False))

    assert h.files() == {}


def test_the_same_file_twice_in_an_email_is_stored_and_counted_once(h):
    h.folder.messages = [(1, _email(attachments=[("first.xlsx", XLSX, b"PK"), ("second.xlsx", XLSX, b"PK")]))]
    result = h.run(FakeMailboxGXSource(require_dkim=False))

    assert h.stored() == ["first.xlsx"]
    assert h.bronze(result)["files_stored"] == 1


@pytest.mark.parametrize("disposition", ["attachment", "inline", None])
def test_an_email_inside_an_email_is_stored_whole(h, disposition):
    inner = email.message_from_bytes(_email(attachments=[("in.xlsx", XLSX, b"PK")]), policy=policy.default)
    msg = email.message_from_bytes(_email(), policy=policy.default)
    msg.add_attachment(inner)
    (part,) = msg.iter_attachments()
    del part["Content-Disposition"]
    if disposition:
        part["Content-Disposition"] = disposition
    h.folder.messages = [(1, msg.as_bytes())]
    h.run(FakeMailboxGXSource(require_dkim=False))

    (key,) = [k for k in h.files() if not k.endswith(".meta.json")]
    assert key.endswith(".eml")
    assert email.message_from_bytes(h.s3.objects[key])["Subject"] == "Synthetic report"


def test_a_filename_never_shapes_the_key(h):
    h.folder.messages = [(1, _email(attachments=[("../../x.y/z", "application/octet-stream", b"1")]))]
    h.run(FakeMailboxGXSource(require_dkim=False))

    (key,) = [k for k in h.files() if not k.endswith(".meta.json")]
    assert key.rsplit("/", 1)[1] == f"{hashlib.sha256(b'1').hexdigest()}.bin"


def test_an_email_with_no_file_stores_nothing_extra(h):
    h.folder.add("02_single_incident")
    h.run(FakeMailboxGXSource(require_dkim=False))

    assert len([k for k in h.s3.objects if k.startswith("raw/")]) == 2
    assert h.files() == {}


def test_a_failed_file_write_is_logged_with_the_emails_hash_and_keeps_the_email(h):
    raw = _email(attachments=[("bad.xlsx", XLSX, b"PK-bad"), ("good.xlsx", XLSX, b"PK-good")])
    h.folder.messages = [(1, raw)]
    h.fail_raw_for = b"PK-bad"
    result = h.run(FakeMailboxGXSource(require_dkim=False))

    digest = hashlib.sha256(raw).hexdigest()
    assert result.success
    assert len(h.created) == 1
    assert h.cursor() == "7:1"
    assert h.stored() == ["good.xlsx"]
    assert any("file" in line and digest in line for line in h.logs)
    assert h.bronze(result)["files_failed"] == 1
    assert h.files_check(result) == (
        False, dg.AssetCheckSeverity.WARN, {"files_failed": 1, "bronze": 1, "silver": 0},
    )


def test_files_that_cannot_be_read_from_the_email_do_not_drop_it(h):
    h.folder.messages = [(1, _email(attachments=[("list.xlsx", XLSX, b"PK")]))]
    with patch.object(mailbox_files, "message_files", side_effect=ValueError("broken MIME")):
        result = h.run(FakeMailboxGXSource(require_dkim=False))

    assert result.success
    assert len(h.created) == 1
    assert h.bronze(result)["files_failed"] == 1


def test_an_email_quarantined_for_its_format_has_its_files_copied_with_it(h):
    h.folder.messages = [(1, _email(attachments=[("list.xlsx", XLSX, b"PK-sheet")]))]
    h.run(FakeMailboxGXSource(require_dkim=False, parse_error="no parser yet"))

    assert len(h.quarantine()) == 1
    assert {k.replace("raw/", "quarantine/", 1): v for k, v in h.files().items()} == h.files("quarantine")
    assert len(h.files("quarantine")) == 2


def test_a_failed_file_copy_is_counted_and_does_not_stop_the_other_copies(h):
    raw = _email(attachments=[("a.xlsx", XLSX, b"PK-a"), ("b.pdf", "application/pdf", b"%PDF"), ("c.xlsx", XLSX, b"PK-c")])
    h.folder.messages = [(1, raw)]
    h.fail_copies_of = ".pdf"
    result = h.run(FakeMailboxGXSource(require_dkim=False, parse_error="no parser yet"))

    assert len(h.quarantine()) == 1
    assert sorted(k.rsplit(".", 1)[1] for k in h.files("quarantine")) == ["json", "json", "json", "xlsx", "xlsx"]
    assert h.metadata(result, "silver")["files_failed"] == 1
    assert h.files_check(result) == (
        False, dg.AssetCheckSeverity.WARN, {"files_failed": 1, "bronze": 0, "silver": 1},
    )
    assert {e.check_name for e in result.get_asset_check_evaluations() if not e.passed} == {
        "files_complete", "quarantine_empty",
    }
    assert any("file" in line and hashlib.sha256(raw).hexdigest() in line for line in h.logs)
    assert h.cursor() == "7:1"


def test_a_replay_reads_only_emails_and_releases_their_files_too(h):
    h.folder.messages = [(1, _email(attachments=[("list.xlsx", XLSX, b"PK-sheet"), ("a.eml", "application/eml", b"x")]))]
    h.run(FakeMailboxGXSource(require_dkim=False, parse_error="no parser yet"))
    result = h.run(FakeMailboxGXSource(require_dkim=False), replay=True)

    assert result.success
    assert h.bronze(result)["records_fetched"] == 1
    assert len(h.created) == 1
    assert not any("cannot replay" in line for line in h.logs)
    assert [k for k in h.s3.objects if k.startswith("quarantine/")] == []
    assert len(h.files()) == 4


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
    h.run(FakeMailboxGXSource(parse_error="no parser yet"))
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
    h.run(FakeMailboxGXSource(parse_error="no parser yet"))
    broken = hashlib.sha256(_eml("01_multi_incident")).hexdigest()
    del h.s3.objects[next(k for k in h.s3.objects if k.startswith("quarantine/") and broken in k and k.endswith(".meta.json"))]

    h.run(FakeMailboxGXSource(), replay=True)

    assert [s["externalId"] for s in h.created] == [
        "fake_mailbox:<synthetic-02_single_incident@security-reports.example>"
    ]


def test_a_replay_that_quarantines_an_email_again_logs_its_previous_reason(h):
    h.folder.add("02_single_incident")
    h.run(FakeMailboxGXSource(parse_error="no parser yet"))

    h.run(FakeMailboxGXSource(parse_error="missing serial"), replay=True)

    (sidecar,) = h.quarantine()
    assert sidecar["reason"] == "missing serial"
    assert any("missing serial" in line and "no parser yet" in line for line in h.logs)


def test_a_replay_deletes_the_quarantined_copy_of_an_email_it_rejects(h):
    kept = _eml("02_single_incident")
    h.folder.messages = [(1, _email(attachments=[("list.xlsx", XLSX, b"PK-sheet")])), (2, kept)]
    h.run(FakeMailboxGXSource(require_dkim=False, parse_error="no parser yet"))
    raw_before = {k: v for k, v in h.s3.objects.items() if k.startswith("raw/")}

    first = h.run(FakeMailboxGXSource(parse_error="no parser yet"), replay=True)
    second = h.run(FakeMailboxGXSource(), replay=True)

    assert not first.success
    assert (h.bronze(first)["rejected"], h.bronze(first)["quarantined"]) == (1, 0)
    assert second.success
    assert h.bronze(second)["records_fetched"] == 1
    assert [k for k in h.s3.objects if k.startswith("quarantine/")] == []
    assert {k: v for k, v in h.s3.objects.items() if k in raw_before} == raw_before


@pytest.mark.parametrize("raw, reason", [
    (b"From: a@x.example, b@x.example\r\n\r\n", "expected exactly one From address, got ['a@x.example', 'b@x.example']"),
    (b"From: spoof@x.example\r\n\r\n", "sender spoof@x.example is not allowlisted"),
    (f"From: {SENDER}\r\n\r\n".encode(), "no Authentication-Results header"),
    (f"Authentication-Results: mx; dkim=fail\r\nFrom: {SENDER}\r\n\r\n".encode(), "no aligned DKIM or DMARC pass in Authentication-Results"),
])
def test_a_rejection_says_why_in_readable_text(raw, reason):
    assert newsletter_mailbox.sender_rejection(raw, {SENDER}, require_auth=True) == reason


def test_a_replayed_email_stays_quarantined_until_every_signal_from_it_is_in_clear_api(h):
    second = "fake_mailbox:<synthetic-02_single_incident@security-reports.example>#2"
    h.folder.add("02_single_incident")
    h.run(FanOutMailboxGXSource(parse_error="no parser yet"))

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
    h.run(OneBadIncidentMailboxGXSource(parse_error="no parser yet"))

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
