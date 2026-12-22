import email
import hashlib
import json
import re
from dataclasses import dataclass
from email import policy
from pathlib import Path
from unittest.mock import patch

import dagster as dg
import pytest

from clear_pipeline.defs.gx_pipeline import factory, inso_weekly, sources
from clear_pipeline.defs.gx_pipeline.factory import build_gx_source_assets
from clear_pipeline.defs.gx_pipeline.sources import InsoGXSource
from clear_pipeline.providers import clear_api, embedding, inso, mailbox_source, newsletter_mailbox, router
from clear_pipeline.providers.llm import EmptyResponseError, TruncatedResponseError, UnusableResponseError
from clear_pipeline.providers.newsletter_mailbox import FolderBatch
from tests.test_gx_pipeline import FakeS3, _FakeEmbedder, _gold_rows

GOLDEN = Path(__file__).parent / "golden" / "inso"
SENDER = "reports@security-reports.example"
REPORT_IDS = {f"inso:SDN/Darfur/IR/20262010/R1:{n}" for n in (1, 2, 3)}
CORRECTION_ID = "inso:SDN/Darfur/IR/20262010/R1-C:1"
L0 = [
    {"id": "loc-sd", "name": "Sudan", "level": 0, "pCode": "SD"},
    {"id": "loc-af", "name": "Afghanistan", "level": 0, "pCode": "AF"},
]


def _eml(name: str) -> bytes:
    return (GOLDEN / f"{name}.eml").read_bytes()


def _answer(name: str) -> dict:
    return json.loads((GOLDEN / f"{name}.answer.json").read_text())


@dataclass
class FakeFolder:
    uidvalidity: int = 7
    messages: list | None = None

    def add(self, *names: str) -> None:
        self.messages = self.messages or []
        start = max((uid for uid, _ in self.messages), default=0)
        self.messages += [(start + i, _eml(n)) for i, n in enumerate(names, start=1)]

    def fetch_after(self, folder, uidvalidity, last_uid):
        after = last_uid if uidvalidity == self.uidvalidity else 0
        return FolderBatch(self.uidvalidity, [(u, raw) for u, raw in (self.messages or []) if u > after])


class FakeLLM:
    def __init__(self):
        single = _answer("02_single_incident")
        self.answers: dict[str, dict] = {
            **{p.name.removesuffix(".answer.json"): json.loads(p.read_text()) for p in GOLDEN.glob("*.answer.json")},
            "05_missing_serial": {**single, "serial": ""},
            "06_unknown_country": {**single, "serial": "TCD/Ouaddai/IR/20261410/R1", "country": "Republic of Chad", "country_in_english": "Republic of Chad"},
            "07_forged_sender": {**single, "serial": "SDN/Khartoum/IR/20261410/R9"},
        }
        self.texts = {inso.parse(_eml(name)).text: name for name in self.answers}
        self.narratives: dict[str, dict] = json.loads((GOLDEN / "12_weekly_list.narratives.json").read_text())
        self.calls: list[str] = []
        self.down = False
        self.errors: dict[str, Exception] = {}

    def incident(self, name: str) -> dict:
        return self.answers[name]["incidents"][0]

    def complete_structured(self, *, user, schema, **_):
        if self.down:
            raise RuntimeError("LLM down")
        if user.startswith("<narrative>"):
            narrative = user.removeprefix("<narrative>\n").removesuffix("\n</narrative>")
            self.calls.append(narrative)
            return schema.model_validate(self.narratives[narrative])
        (name,) = [name for text, name in self.texts.items() if text in user]
        self.calls.append(name)
        if name in self.errors:
            raise self.errors[name]
        return schema.model_validate(self.answers[name])


class Harness:
    def __init__(self, tmp_path, fake_redis):
        self.warehouse = f"file://{tmp_path / 'warehouse'}"
        self.catalog_uri = f"sqlite:///{tmp_path / 'catalog.db'}"
        self.s3 = FakeS3()
        self.redis = fake_redis
        self.folder = FakeFolder()
        self.llm = FakeLLM()
        self.created: list[dict] = []
        self.updated: list[dict] = []
        self.texts: dict[str, dict] = {}
        self.fail_texts = False
        self.embedder = _FakeEmbedder()
        self.fail_s3_writes = False
        self.fail_quarantine_copy = False
        self.fail_silver = False
        self.fail_raw_for: bytes | None = None
        self.source = InsoGXSource()
        defs_list = build_gx_source_assets(self.source)
        self.assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
        self.checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]

    def _create(self, data):
        self.created.append(data)
        return {"id": f"sig-{len(self.created)}", **data}

    def _update(self, data):
        self.updated.append(data)
        return {"id": data["externalId"], **data}

    def _store_text(self, **report):
        if self.fail_texts:
            raise clear_api.ClearApiError("clear-api refuses the text")
        self.texts[report["report_id"]] = report
        return {"reportId": report["report_id"], "chunksDeleted": 0, "chunksInserted": len(report["chunks"])}

    def _source_id(self, name):
        if self.fail_silver:
            raise RuntimeError("clear-api down")
        return "src-inso"

    def _put(self, Bucket, Key, Body, **kw):
        if self.fail_s3_writes and Key.startswith("raw/"):
            raise OSError("S3 down")
        if self.fail_quarantine_copy and Key.startswith("quarantine/") and Key.endswith(".eml"):
            raise OSError("S3 down")
        if self.fail_raw_for is not None and Body == self.fail_raw_for:
            raise OSError("S3 down")
        FakeS3.put_object(self.s3, Bucket, Key, Body, **kw)

    def run(self, *, require_dkim=True, replay=False, gate=True, context=True) -> dg.ExecuteInProcessResult:
        self.created.clear()
        self.updated.clear()
        with (
            patch.object(self.s3, "put_object", side_effect=self._put),
            patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=self.s3),
            patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", self.warehouse),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", self.catalog_uri),
            patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=self._create),
            patch("clear_pipeline.defs.gx_pipeline.factory.update_signal_content", side_effect=self._update),
            patch.object(sources, "get_source_id_by_name", side_effect=self._source_id),
            patch.object(sources, "get_locations_by_level", return_value=L0),
            patch.object(sources.settings, "inso_allowed_senders", f"{SENDER}, other@security-reports.example"),
            patch.object(sources.settings, "inso_require_dkim", require_dkim),
            patch.object(newsletter_mailbox, "fetch_after", side_effect=self.folder.fetch_after),
            patch.object(newsletter_mailbox, "_redis", self.redis),
            patch.object(mailbox_source, "make_llm_provider", return_value=self.llm),
            patch.object(inso_weekly, "make_llm_provider", return_value=self.llm),
            patch.object(sources.settings, "router_context_active", context),
            patch.object(sources.settings, "router_gate_active", gate),
            patch.object(router.jev, "classify_occurrence_analysis", side_effect=AssertionError("INSO carries its own route")),
            patch.object(embedding, "make_embedding_provider", return_value=self.embedder),
            patch.object(clear_api, "upsert_knowledgebase_chunks", side_effect=self._store_text),
        ):
            run_config = {"ops": {"inso_bronze": {"config": {"replay": True}}}} if replay else None
            return dg.materialize(self.assets + self.checks, run_config=run_config, raise_on_error=False)

    @property
    def gold(self) -> dict:
        rows = _gold_rows(self.warehouse, self.catalog_uri, source="inso")
        for row in rows.values():
            row["signalInput"] = json.loads(row.pop("signalInputJson"))
        return rows

    @property
    def cursor(self):
        return self.redis.get("inso:last_synced")

    def quarantine(self) -> dict[str, dict]:
        return {k: json.loads(v) for k, v in self.s3.objects.items()
                if k.startswith("quarantine/inso/") and k.endswith(".meta.json")}

    def check(self, result, name) -> dg.AssetCheckEvaluation:
        (evaluation,) = [e for e in result.get_asset_check_evaluations() if e.check_name == name]
        return evaluation


@pytest.fixture
def h(tmp_path, fake_redis):
    return Harness(tmp_path, fake_redis)


def _signal(h, external_id) -> dict:
    return h.gold[external_id]["signalInput"]


def test_multi_and_single_incident_emails_become_one_signal_per_incident(h):
    h.folder.add("01_multi_incident", "02_single_incident")
    result = h.run()

    assert result.success
    assert set(h.gold) == {
        "inso:SDN/Darfur/IR/20262010/R1:1",
        "inso:SDN/Darfur/IR/20262010/R1:2",
        "inso:SDN/Darfur/IR/20262010/R1:3",
        "inso:SDN/Khartoum/IR/20261410/R1:1",
    }
    assert sorted(c["externalId"] for c in h.created) == sorted(h.gold)
    assert h.check(result, "quarantine_empty").passed


def test_an_incident_signal_carries_its_own_place_date_and_casualties(h):
    h.folder.add("01_multi_incident")
    h.run()

    market = _signal(h, "inso:SDN/Darfur/IR/20262010/R1:1")
    assert market["publishedAt"] == "2026-10-20T09:30:00+00:00"
    assert market["title"] == "RSF shelling of El Fasher city market"
    assert market["description"].startswith("On 18 October, the RSF shelled a market in El Fasher city")
    assert market["rawData"]["incident"]["start_date"] == "2026-10-18"
    assert (market["startDate"], market["startDateAccuracy"]) == ("2026-10-18", "DAY")
    assert (market["endDate"], market["endDateAccuracy"]) == (None, None)
    assert market["actors"] == ["RSF"]
    assert market["countryIds"] == ["loc-sd"]
    assert market["rawData"]["incident"]["source_text"].endswith("nine injuries among civilians.")
    incident = market["rawData"]["incident"]
    assert (incident["killed"], incident["injured"], market["casualties"]) == (4, 9, 13)
    assert market["rawData"]["report"]["serial"] == "SDN/Darfur/IR/20262010/R1"
    assert "Mid-October confirmed" not in json.dumps(market)
    assert not any("Kutum" in _signal(h, x)["description"] for x in h.gold)


def test_the_sender_address_is_not_in_the_signal(h):
    h.folder.add("01_multi_incident")
    h.run()
    assert SENDER.encode() in _eml("01_multi_incident")
    assert all(SENDER not in json.dumps(_signal(h, external_id)) for external_id in h.gold)


def test_gx_sends_only_the_country_so_the_drain_locates_each_incident(h):
    h.folder.add("01_multi_incident")
    h.run()
    for external_id in h.gold:
        signal = _signal(h, external_id)
        assert signal["countryIds"] == ["loc-sd"]
        assert not {"locationId", "lat", "lng", "pointName"} & signal.keys()


def test_an_unknown_actor_is_not_sent_as_a_name(h):
    h.folder.add("01_multi_incident")
    h.run()
    tawila = _signal(h, "inso:SDN/Darfur/IR/20262010/R1:2")
    assert tawila["rawData"]["incident"]["event_actors"] == ["UNKNOWN"]
    assert "actors" not in tawila


def test_none_reported_is_zero_and_unspecified_is_null(h):
    h.folder.add("01_multi_incident")
    h.run()
    tawila = _signal(h, "inso:SDN/Darfur/IR/20262010/R1:2")
    nyala = _signal(h, "inso:SDN/Darfur/IR/20262010/R1:3")
    assert (tawila["rawData"]["incident"]["killed"], tawila["rawData"]["incident"]["injured"]) == (None, None)
    assert "casualties" not in tawila
    assert (nyala["rawData"]["incident"]["killed"], nyala["rawData"]["incident"]["injured"]) == (0, 0)
    assert nyala["casualties"] == 0
    assert h.gold["inso:SDN/Darfur/IR/20262010/R1:3"]["casualtiesContribution"] == 0
    assert h.gold["inso:SDN/Darfur/IR/20262010/R1:2"]["casualtiesContribution"] is None


def test_casualties_are_the_injured_when_no_death_count_is_given(h):
    h.folder.add("03_new_year")
    h.run()
    incidents = [(s["rawData"]["incident"], s.get("casualties")) for s in (_signal(h, x) for x in h.gold)]
    assert [(i["killed"], c) for i, c in incidents if i["injured"] == 1] == [(None, 1)]


def test_the_year_rolls_back_across_new_year(h):
    h.folder.add("03_new_year")
    h.run()
    assert _signal(h, "inso:SDN/Kassala/IR/20270201/R1:1")["startDate"] == "2026-12-30"
    assert _signal(h, "inso:SDN/Kassala/IR/20270201/R1:2")["startDate"] == "2027-01-01"


def test_an_incident_over_several_days_has_an_end_date_whose_year_follows_the_start(h):
    h.llm.incident("03_new_year").update(end_day=2, end_month=1)
    h.folder.add("03_new_year")
    h.run()
    signal = _signal(h, "inso:SDN/Kassala/IR/20270201/R1:1")
    assert (signal["startDate"], signal["endDate"]) == ("2026-12-30", "2027-01-02")
    assert (signal["startDateAccuracy"], signal["endDateAccuracy"]) == ("DAY", "DAY")


def test_a_month_only_date_is_the_first_of_the_month_at_month_accuracy(h):
    h.llm.incident("02_single_incident").update(start_day=None)
    h.folder.add("02_single_incident")
    h.run()
    signal = _signal(h, "inso:SDN/Khartoum/IR/20261410/R1:1")
    assert (signal["startDate"], signal["startDateAccuracy"]) == ("2026-10-01", "MONTH")


def test_an_incident_with_no_stated_date_has_no_date_not_the_report_date(h):
    h.llm.incident("02_single_incident").update(start_day=None, start_month=None)
    h.folder.add("02_single_incident")
    h.run()
    signal = _signal(h, "inso:SDN/Khartoum/IR/20261410/R1:1")
    assert signal["rawData"]["incident"]["start_date"] is None
    assert (signal["startDate"], signal["startDateAccuracy"]) == (None, None)


@pytest.mark.parametrize("field", ["killed", "injured"])
def test_a_negative_casualty_count_quarantines_the_email(h, field):
    h.llm.incident("02_single_incident")[field] = -1
    h.folder.add("02_single_incident")
    assert not h.run().success
    (sidecar,) = h.quarantine().values()
    assert (sidecar["stage"], field in sidecar["reason"]) == ("extract", True)
    assert h.created == []


@pytest.mark.parametrize("error", [TruncatedResponseError, EmptyResponseError, UnusableResponseError])
def test_an_unusable_answer_quarantines_its_email_and_the_next_ones_go_through(h, error):
    h.llm.errors["09_alert"] = error("no usable answer")
    h.folder.add("09_alert", "02_single_incident")
    assert not h.run().success
    (sidecar,) = h.quarantine().values()
    assert (sidecar["stage"], sidecar["imapUid"]) == ("extract", 1)
    assert [c["externalId"] for c in h.created] == ["inso:SDN/Khartoum/IR/20261410/R1:1"]
    assert h.cursor == "7:2"


def _extracted(h) -> dict[str, dict]:
    return {k: json.loads(v) for k, v in h.s3.objects.items() if k.startswith("extracted/inso/")}


def test_the_answer_is_stored_per_prompt_version_with_the_analysis_text(h):
    h.folder.add("01_multi_incident")
    assert h.run().success
    ((key, stored),) = _extracted(h).items()
    assert key.endswith(f"/{h.source.extraction_version}.json")
    assert [i["title"] for i in stored["incidents"]][0] == "RSF shelling of El Fasher city market"
    assert stored["analysis_text"] == _answer("01_multi_incident")["analysis_text"]


def test_a_rerun_reads_the_stored_answer_instead_of_calling_the_model(h):
    h.folder.add("02_single_incident")
    h.fail_silver = True
    assert not h.run().success
    h.fail_silver = False
    assert h.run().success
    assert h.llm.calls == ["02_single_incident"]


def test_a_new_prompt_version_reads_the_email_again(h):
    h.folder.add("02_single_incident")
    h.fail_silver = True
    h.run()
    h.fail_silver = False
    with patch.object(h.source, "extraction_version", "inso-email-vNext"):
        assert h.run().success
    assert h.llm.calls == ["02_single_incident"] * 2
    assert len(_extracted(h)) == 2


def test_an_answer_that_fails_a_check_is_quarantined_and_never_stored(h):
    h.llm.incident("02_single_incident").update(source_text="Armed men stole a car.")
    h.folder.add("02_single_incident")
    assert not h.run().success
    (sidecar,) = h.quarantine().values()
    assert (sidecar["stage"], "not verbatim" in sidecar["reason"]) == ("extract", True)
    assert _extracted(h) == {} and h.created == []


def test_a_casualty_figure_the_email_does_not_state_is_left_empty_and_the_email_goes_through(h):
    h.llm.incident("02_single_incident").update(injured=4)
    h.folder.add("02_single_incident")
    assert h.run().success
    assert h.quarantine() == {}
    (incident,) = (signal["rawData"]["incident"] for signal in h.created)
    assert (incident["injured"], incident["injured_words"]) == (None, "")


@pytest.mark.parametrize("name, signal_ids", [
    ("08_report_correction", {"inso:SDN/Darfur/IR/20262010/R1-C:1"}),
    ("09_alert", {"inso:SDN/Khartoum/IR/20262210/A1:1"}),
    ("10_alert_update", {"inso:SDN/Khartoum/IR/20262210/A1-U1:1"}),
    ("11_alert_update_fr", {"inso:SDN/Kassala/IR/20262310/A2-U1:1"}),
    ("14_report", {"inso:SDN/WhiteNile/IR/20262410/R1:1", "inso:SDN/WhiteNile/IR/20262410/R1:2"}),
])
def test_each_report_and_alert_type_becomes_signals(h, name, signal_ids):
    h.folder.add(name)
    assert h.run().success
    assert {c["externalId"] for c in h.created} == signal_ids


def _retracted(h) -> set[str]:
    return {external_id for external_id, row in h.gold.items() if row["retracted"]}


def test_a_correction_retracts_the_signals_of_its_report_in_clear_api(h):
    h.folder.add("01_multi_incident")
    assert h.run().success
    pushed = {c["externalId"] for c in h.created}
    h.folder.add("08_report_correction")
    assert h.run().success
    assert _retracted(h) == REPORT_IDS
    assert {c["externalId"] for c in h.created} == {CORRECTION_ID}
    assert {u["externalId"] for u in h.updated if u["retracted"]} == pushed
    assert all(u["contentHash"] for u in h.updated)


def test_a_report_that_arrives_after_its_correction_is_never_created(h):
    h.folder.add("08_report_correction")
    assert h.run().success
    h.folder.add("01_multi_incident")
    assert h.run().success
    assert h.created == [] and h.updated == []
    assert CORRECTION_ID not in _retracted(h)


def test_a_report_and_its_correction_in_one_run_create_only_the_correction(h):
    h.folder.add("01_multi_incident", "08_report_correction")
    assert h.run().success
    assert {c["externalId"] for c in h.created} == {CORRECTION_ID}


def test_an_alert_update_does_not_retract_its_alert(h):
    h.folder.add("09_alert")
    assert h.run().success
    h.folder.add("10_alert_update")
    assert h.run().success
    assert _retracted(h) == set() and h.updated == []


def test_a_second_email_with_a_serial_already_stored_is_quarantined(h):
    h.folder.add("02_single_incident")
    assert h.run().success
    resent = _eml("02_single_incident").replace(b"Message-ID: <synthetic-", b"Message-ID: <resent-", 1)
    h.folder.messages.append((99, resent))
    with patch.object(sources, "capture_message") as alert:
        assert not h.run().success
    assert h.created == []
    (call,) = alert.call_args_list
    assert call.args[0].startswith("INSO email quarantined: serial SDN/Khartoum/IR/20261410/R1 already came in another email")
    assert call.kwargs["fingerprint"] == ["inso-serial-reused", "SDN/Khartoum/IR/20261410/R1"]
    (sidecar,) = h.quarantine().values()
    assert sidecar["stage"] == "silver"
    assert "serial SDN/Khartoum/IR/20261410/R1 already came in another email" in sidecar["reason"]


def test_an_email_without_message_id_is_quarantined_before_the_llm(h):
    raw = re.sub(rb"^Message-ID:.*\r?\n", b"", _eml("02_single_incident"), count=1, flags=re.MULTILINE)
    assert b"Message-ID" not in raw
    h.folder.messages = [(1, raw)]
    with patch.object(sources, "capture_message") as alert:
        assert not h.run().success
    assert h.created == [] and h.llm.calls == []
    (call,) = alert.call_args_list
    assert call.args[0].startswith("INSO email quarantined: email sent ")
    assert call.kwargs["fingerprint"] == ["inso-no-message-id"] and call.kwargs["level"] == "warning"
    (sidecar,) = h.quarantine().values()
    assert sidecar["stage"] == "extract" and "has no Message-ID" in sidecar["reason"]


def test_a_report_forwarded_a_year_late_keeps_the_year_of_its_date_and_time(h):
    raw = _eml("02_single_incident").replace(b"14 Oct 2026 16:05", b"14 Oct 2027 16:05")
    h.folder.messages = [(1, raw)]
    assert h.run().success
    assert _signal(h, "inso:SDN/Khartoum/IR/20261410/R1:1")["startDate"] == "2026-10-14"


def test_the_year_comes_from_the_email_date_without_a_report_date(h):
    h.llm.answers["02_single_incident"]["report_date"] = None
    h.folder.add("02_single_incident")
    assert h.run().success
    assert _signal(h, "inso:SDN/Khartoum/IR/20261410/R1:1")["startDate"] == "2026-10-14"


def _forwarded(name: str, sent: bytes, forwarded: bytes) -> bytes:
    raw = _eml(name)
    assert raw.count(b"Date: " + sent) == 1
    return raw.replace(b"Date: " + sent, b"Date: " + forwarded)


def test_a_forwarded_report_is_published_on_its_report_date(h):
    h.folder.messages = [(1, _forwarded("02_single_incident", b"Wed, 14 Oct 2026", b"Sat, 17 Oct 2026"))]
    assert h.run().success
    signal = _signal(h, "inso:SDN/Khartoum/IR/20261410/R1:1")
    assert signal["publishedAt"] == "2026-10-14T00:00:00+00:00"
    assert signal["rawData"]["report"]["sent_at"] == "2026-10-17T16:05:00+00:00"


@pytest.mark.parametrize("report_date", [
    pytest.param(None, id="no-report-date"),
    pytest.param("2026-10-14", id="same-day-keeps-the-time"),
    pytest.param("2026-11-14", id="report-date-after-the-email"),
    pytest.param("2028-10-14", id="report-date-two-years-after-the-email"),
])
def test_the_email_date_replaces_a_report_date_that_is_missing_or_not_earlier(h, report_date):
    h.llm.answers["02_single_incident"]["report_date"] = report_date
    h.folder.add("02_single_incident")
    assert h.run().success
    signal = _signal(h, "inso:SDN/Khartoum/IR/20261410/R1:1")
    assert signal["publishedAt"] == "2026-10-14T16:05:00+00:00"
    assert signal["startDate"] == "2026-10-14"


def test_the_analysis_text_of_a_forwarded_report_is_stored_at_its_report_date(h):
    h.folder.messages = [(1, _forwarded("01_multi_incident", b"Tue, 20 Oct 2026", b"Fri, 23 Oct 2026"))]
    assert h.run().success
    assert h.texts[ANALYSIS_ID]["published_at"] == "2026-10-20T00:00:00+00:00"


def test_a_monthly_report_is_stored_at_the_email_date_even_with_an_earlier_report_date(h):
    h.llm.answers["13_monthly_report"]["report_date"] = "2026-10-31"
    h.folder.add("13_monthly_report")
    assert h.run().success
    assert h.texts[MONTHLY_ID]["published_at"] == "2026-11-02T06:00:00+00:00"


def test_html_only_email_goes_through(h):
    h.folder.add("04_html_only")
    assert h.run().success
    assert set(h.gold) == {"inso:SDN/Khartoum/IR/20261410/R2:1"}


def test_bronze_keeps_the_email_verbatim_with_its_provenance(h):
    h.folder.add("02_single_incident")
    h.run()
    import hashlib

    digest = hashlib.sha256(_eml("02_single_incident")).hexdigest()
    key = f"raw/inso/2026-10-14/{digest}.eml"
    assert h.s3.objects[key] == _eml("02_single_incident")
    sidecar = json.loads(h.s3.objects[f"raw/inso/2026-10-14/{digest}.meta.json"])
    assert sidecar["imapUid"] == 1 and sidecar["uidValidity"] == 7 and sidecar["folder"] == "INSO-TEST"
    assert sidecar["authenticationResults"].startswith("mx.mailbox.example; dkim=pass")
    assert _signal(h, "inso:SDN/Khartoum/IR/20261410/R1:1")["rawS3Key"] == key


def test_classification_maps_level3_to_level2_glide_relevance_and_severity(h):
    h.llm.incident("02_single_incident")["event_type"] = "Looting / property destruction"
    h.folder.add("02_single_incident")
    assert h.run().success
    row = h.gold["inso:SDN/Khartoum/IR/20261410/R1:1"]
    assert row["eventType"] == "strategic developments / political violence"
    assert row["relevanceScore"] == 1.0
    assert row["severity"] == 2
    assert row["signalInput"]["severity"] == 2
    assert h.llm.calls == ["02_single_incident"]


@pytest.mark.parametrize("label, event_type", [
    pytest.param("other", "other", id="other-is-the-catch-all"),
    pytest.param("other political violence", "strategic developments / political violence", id="other-political"),
])
def test_the_two_other_labels_map_to_their_own_codes(h, label, event_type):
    h.llm.incident("02_single_incident")["event_type"] = label
    h.folder.add("02_single_incident")
    assert h.run().success
    assert h.gold["inso:SDN/Khartoum/IR/20261410/R1:1"]["eventType"] == event_type


def test_not_relevant_scores_zero_and_unknown_severity_stays_null(h):
    h.llm.incident("02_single_incident").update(relevance="NOT_RELEVANT", severity=None)
    h.folder.add("02_single_incident")
    assert h.run().success
    row = h.gold["inso:SDN/Khartoum/IR/20261410/R1:1"]
    assert row["relevanceScore"] == 0.0
    assert row["severity"] is None
    assert row["signalInput"]["severity"] is None


@pytest.mark.parametrize("name, stage, reason", [
    pytest.param("05_missing_serial", "extract", "serial", id="missing-serial"),
    pytest.param("06_unknown_country", "silver", "'Republic of Chad' matches no country location", id="unknown-country"),
])
def test_a_quarantined_email_turns_the_run_red_but_the_good_ones_go_through(h, name, stage, reason):
    h.folder.add("02_single_incident", name)
    result = h.run()

    assert not result.success
    check = h.check(result, "quarantine_empty")
    assert not check.passed
    assert check.metadata["quarantined"].value == 1
    (sidecar,) = h.quarantine().values()
    assert sidecar["stage"] == stage
    assert reason in sidecar["reason"]
    assert sidecar["imapUid"] == 2
    assert [c["externalId"] for c in h.created] == ["inso:SDN/Khartoum/IR/20261410/R1:1"]
    assert h.cursor == "7:2"


def test_a_quarantined_email_keeps_its_bytes_for_replay(h):
    h.folder.add("05_missing_serial")
    h.run()
    (key,) = [k for k in h.s3.objects if k.startswith("quarantine/inso/") and k.endswith(".eml")]
    assert h.s3.objects[key] == _eml("05_missing_serial")


def test_a_failed_quarantine_copy_at_extract_fails_the_files_check_as_a_warning(h):
    msg = email.message_from_bytes(_eml("05_missing_serial"), policy=policy.default)
    msg.make_mixed()
    msg.add_attachment(b"%PDF", maintype="application", subtype="pdf", filename="map.pdf")
    h.folder.messages = [(1, msg.as_bytes())]
    with patch.object(h.s3, "copy_object", side_effect=OSError("S3 down")):
        result = h.run()

    check = h.check(result, "files_complete")
    assert (check.passed, check.severity) == (False, dg.AssetCheckSeverity.WARN)
    assert {k: v.value for k, v in check.metadata.items()} == {
        "files_failed": 2, "bronze": 0, "extract": 2, "silver": 0, "context": 0,
    }


def test_a_forged_sender_is_stored_nowhere_but_the_good_ones_go_through(h):
    h.folder.add("02_single_incident", "07_forged_sender")
    result = h.run()

    check = h.check(result, "quarantine_empty")
    assert not check.passed
    assert check.metadata["rejected"].value == 1
    assert check.metadata["quarantined"].value == 0
    assert h.quarantine() == {}
    assert _eml("07_forged_sender") not in h.s3.objects.values()
    assert [c["externalId"] for c in h.created] == ["inso:SDN/Khartoum/IR/20261410/R1:1"]
    assert h.cursor == "7:2"


def test_a_sender_off_the_allowlist_is_rejected(h):
    raw = _eml("02_single_incident").replace(SENDER.encode(), b"spoof@security-reports.example")
    h.folder.messages = [(1, raw)]
    result = h.run()
    assert h.check(result, "quarantine_empty").metadata["rejected"].value == 1
    assert h.s3.objects == {}
    assert h.created == []


def test_dkim_signed_by_another_domain_is_not_a_pass(h):
    raw = _eml("02_single_incident").replace(
        b"dkim=pass\n header.d=security-reports.example", b"dkim=pass\n header.d=attacker.example",
    ).replace(b"dmarc=pass", b"dmarc=fail")
    h.folder.messages = [(1, raw)]
    result = h.run()
    assert h.check(result, "quarantine_empty").metadata["rejected"].value == 1
    assert h.s3.objects == {}


def test_dkim_can_be_relaxed_by_configuration(h):
    h.folder.add("07_forged_sender")
    assert h.run(require_dkim=False).success
    assert set(h.gold) == {"inso:SDN/Khartoum/IR/20261410/R9:1"}


def test_each_email_is_processed_once(h):
    h.folder.add("02_single_incident")
    h.run()
    h.folder.add("01_multi_incident")
    h.llm.calls.clear()
    h.run()
    assert h.cursor == "7:2"
    assert h.llm.calls == ["01_multi_incident"]
    assert len(h.created) == 3


def test_a_uidvalidity_change_rescans_the_folder_without_duplicates(h):
    h.folder.add("01_multi_incident", "02_single_incident")
    h.run()
    h.folder.uidvalidity = 8
    result = h.run()
    assert result.success
    assert h.cursor == "8:2"
    assert len(h.gold) == 4
    assert h.created == []


def test_the_cursor_does_not_advance_when_bronze_fails(h):
    h.folder.add("02_single_incident")
    h.fail_s3_writes = True
    h.run()
    assert h.cursor is None
    h.fail_s3_writes = False
    assert h.run().success
    assert h.cursor == "7:1"
    assert set(h.gold) == {"inso:SDN/Khartoum/IR/20261410/R1:1"}


def test_an_email_that_fails_after_bronze_is_fetched_again(h):
    h.llm.down = True
    h.folder.add("02_single_incident")
    assert not h.run().success
    assert h.cursor is None
    h.llm.down = False
    assert h.run().success
    assert h.cursor == "7:1"
    assert set(h.gold) == {"inso:SDN/Khartoum/IR/20261410/R1:1"}


def test_a_cursor_staged_by_a_failed_run_is_not_committed_by_a_later_one(h):
    h.folder.add("01_multi_incident", "02_single_incident")
    h.llm.down = True
    assert not h.run().success
    h.llm.down = False
    h.fail_raw_for = _eml("02_single_incident")
    h.run()
    assert h.cursor is None
    h.fail_raw_for = None
    assert h.run().success
    assert h.cursor == "7:2"
    assert "inso:SDN/Khartoum/IR/20261410/R1:1" in h.gold


def test_empty_credentials_refuse_to_poll(h):
    with (
        patch.object(newsletter_mailbox.settings, "clear_mailbox_imap_host", "imap.example"),
        patch.object(newsletter_mailbox.settings, "clear_mailbox_imap_user", ""),
        patch.object(newsletter_mailbox.settings, "clear_mailbox_imap_password", ""),
        pytest.raises(RuntimeError, match="credentials are not configured"),
    ):
        newsletter_mailbox.fetch_after("INSO-TEST", None, 0)


def test_the_drain_reads_the_country_of_an_incident_from_its_signal():
    from clear_pipeline.defs.signals.connectors import CONNECTORS_BY_SOURCE

    connector = CONNECTORS_BY_SOURCE["inso"]
    created = {
        "id": "sig-1", "externalId": "inso:SDN/Darfur/IR/20262010/R1:2", "title": "Similarly, on 19 October…",
        "publishedAt": "2026-10-20T09:30:00+00:00", "description": "d",
        "countries": [{"id": "loc-sd", "name": "Sudan", "pCode": "SD"}],
    }
    view = connector.project(connector.parse(_eml("01_multi_incident")), created)
    assert (view.external_id, view.title) == (created["externalId"], created["title"])
    assert (view.location_name, view.country_code) == ("Sudan", "sd")


@pytest.mark.parametrize("query", ["PENDING_SIGNALS", "PENDING_RECOMPUTES", "EVENT_MEMBERS", "SIGNAL_FOR_RELOCATE"])
def test_every_query_that_feeds_the_drain_asks_for_the_country_name(query):
    from clear_pipeline.providers import clear_api

    assert "countries { id name pCode }" in getattr(clear_api, query)


ANALYSIS_ID = "inso:SDN/Darfur/IR/20262010/R1:analysis"
MONTHLY_ID = "inso:monthly:loc-sd:2026-11-02:" + hashlib.sha256(inso.parse(_eml("13_monthly_report")).subject.encode()).hexdigest()[:8]


def test_the_analysis_text_goes_to_the_knowledge_base_and_creates_no_signal(h):
    h.folder.add("01_multi_incident")
    assert h.run().success

    ((report_id, report),) = h.texts.items()
    assert report_id == ANALYSIS_ID
    assert report["report_title"] == inso.parse(_eml("01_multi_incident")).subject
    assert report["published_at"] == "2026-10-20T09:30:00+00:00"
    assert report["s3_key"].startswith("raw/inso/2026-10-20/")
    (chunk,) = report["chunks"]
    assert _answer("01_multi_incident")["analysis_text"] in chunk["chunkText"]
    assert (chunk["locationIds"], chunk["eventTypes"]) == (["loc-sd"], [])
    assert len(h.created) == 3 and ANALYSIS_ID not in h.gold


def test_an_email_without_analysis_stores_no_text(h):
    h.llm.answers["02_single_incident"]["analysis_text"] = " "
    h.folder.add("02_single_incident")
    assert h.run().success
    assert h.texts == {} and len(h.created) == 1


def test_with_the_gate_off_the_analysis_text_is_a_signal_too(h):
    h.folder.add("01_multi_incident")
    assert h.run(gate=False).success
    assert ANALYSIS_ID in h.texts
    assert len(h.created) == 4 and ANALYSIS_ID in h.gold


def test_a_monthly_report_goes_to_the_knowledge_base_and_creates_no_signal(h):
    h.folder.add("13_monthly_report")
    assert h.run().success
    assert "Forty incidents affected NGOs" in h.texts[MONTHLY_ID]["chunks"][0]["chunkText"]
    assert h.texts[MONTHLY_ID]["chunks"][0]["locationIds"] == ["loc-sd"]
    assert h.created == [] and h.gold == {}


def test_two_monthly_reports_sent_on_one_day_are_both_kept(h):
    september = _eml("13_monthly_report").replace(b"monthly report, October", b"monthly report, September")
    h.folder.messages = [(1, _eml("13_monthly_report")), (2, september)]
    assert h.run().success
    assert len(h.texts) == 2


@pytest.mark.parametrize("outage", ["clear-api", "embedding"])
def test_a_text_that_cannot_be_stored_quarantines_its_email_until_a_replay(h, outage):
    def down(*_, **__):
        raise RuntimeError("embedding down")

    h.folder.add("01_multi_incident", "13_monthly_report")
    h.fail_texts = outage == "clear-api"
    with patch.object(h.embedder, "embed", side_effect=down if outage == "embedding" else h.embedder.embed), \
         patch("clear_pipeline.defs.knowledgebase.router_context._SLEEP"):
        result = h.run()

    check = h.check(result, "quarantine_empty")
    assert not result.success and check.metadata["context"].value == 2
    assert {s["stage"] for s in h.quarantine().values()} == {"context"}
    assert len(h.created) == 3
    assert h.cursor == "7:2" and h.texts == {}

    h.fail_texts = True
    assert not h.run(replay=True).success
    assert len(h.quarantine()) == 2

    h.fail_texts = False
    assert h.run(replay=True).success
    assert set(h.texts) == {ANALYSIS_ID, MONTHLY_ID}
    assert h.created == []
    assert not [k for k in h.s3.objects if k.startswith("quarantine/")]


def test_a_replayed_report_leaves_quarantine_once_its_signals_and_its_text_are_stored(h):
    serial = h.llm.answers["01_multi_incident"]["serial"]
    h.llm.answers["01_multi_incident"]["serial"] = ""
    h.folder.add("01_multi_incident")
    assert not h.run().success

    h.llm.answers["01_multi_incident"]["serial"] = serial
    assert h.run(replay=True).success
    assert ANALYSIS_ID in h.texts and len(h.created) == 3
    assert h.quarantine() == {}


def test_a_crash_before_the_text_is_stored_keeps_a_replayed_email_in_quarantine(h):
    serial = h.llm.answers["01_multi_incident"]["serial"]
    h.llm.answers["01_multi_incident"]["serial"] = ""
    h.folder.add("01_multi_incident")
    assert not h.run().success

    h.llm.answers["01_multi_incident"]["serial"] = serial
    h.fail_texts = h.fail_quarantine_copy = True
    with patch("clear_pipeline.defs.knowledgebase.router_context._SLEEP"):
        assert not h.run(replay=True).success
    assert h.created == [] and h.texts == {}

    h.fail_texts = h.fail_quarantine_copy = False
    h.run()
    assert len(h.created) == 3 and h.texts == {}
    assert len(h.quarantine()) == 1

    assert h.run(replay=True).success
    assert ANALYSIS_ID in h.texts and h.created == []
    assert h.quarantine() == {}


def test_a_held_text_is_never_written_to_quarantine_without_its_pending_flag(h):
    h.folder.add("13_monthly_report")
    h.fail_texts = True
    with patch("clear_pipeline.defs.gx_pipeline.factory.lake.write_json", wraps=factory.lake.write_json) as write, \
         patch("clear_pipeline.defs.knowledgebase.router_context._SLEEP"):
        h.run()
    held = [c.args[3] for c in write.call_args_list if c.args[2].startswith("quarantine/")]
    assert held and all(meta.get("textPending") for meta in held)


def test_a_text_that_the_knowledge_base_step_skips_quarantines_its_email(h):
    h.folder.add("13_monthly_report")
    with patch("clear_pipeline.defs.knowledgebase.router_context._chunks_for", return_value=[]):
        result = h.run()
    assert h.texts == {}
    assert h.check(result, "quarantine_empty").metadata["context"].value == 1
    assert [s["textPending"] for s in h.quarantine().values()] == [True]


def test_a_release_that_failed_is_done_by_the_next_run(h):
    answer = h.llm.answers["02_single_incident"]
    serial, answer["serial"], answer["analysis_text"] = answer["serial"], "", None
    h.folder.add("02_single_incident")
    assert not h.run().success

    answer["serial"] = serial
    with patch("clear_pipeline.defs.gx_pipeline.factory.lake.delete", side_effect=OSError("S3 down")):
        assert not h.run(replay=True).success
    assert len(h.created) == 1 and len(h.quarantine()) == 1

    assert h.run().success
    assert h.created == [] and h.quarantine() == {}


@pytest.mark.parametrize("name", ["01_multi_incident", "13_monthly_report"])
def test_a_replay_with_the_context_switch_off_keeps_the_text_in_quarantine(h, name):
    h.folder.add(name)
    h.fail_texts = True
    with patch("clear_pipeline.defs.knowledgebase.router_context._SLEEP"):
        assert not h.run().success

    h.fail_texts = False
    h.run(replay=True, context=False)
    assert h.texts == {} and len(h.quarantine()) == 1

    assert h.run(replay=True).success
    assert len(h.texts) == 1 and h.quarantine() == {}


def test_a_replayed_monthly_report_with_both_switches_off_stays_until_its_signal_is_sent(h):
    h.folder.add("13_monthly_report")
    h.fail_texts = True
    with patch("clear_pipeline.defs.knowledgebase.router_context._SLEEP"):
        assert not h.run().success

    with patch.object(h, "_create", side_effect=clear_api.ClearApiError("clear-api down")):
        h.run(replay=True, gate=False, context=False)
    assert len(h.quarantine()) == 1

    h.run(gate=False, context=False)
    assert [s["externalId"] for s in h.created] == [MONTHLY_ID]
    assert h.quarantine() == {}
