import json
from email.message import EmailMessage
from unittest.mock import patch

import dagster as dg
import pytest

from clear_pipeline.defs.gx_pipeline import sources
from clear_pipeline.defs.gx_pipeline.factory import build_gx_source_assets
from clear_pipeline.defs.gx_pipeline.sources import IomDtmNewsletterGXSource
from clear_pipeline.defs.signals import connectors, stages
from clear_pipeline.defs.signals.connectors import CONNECTORS_BY_SOURCE, IomDtmNewsletterConnector
from clear_pipeline.providers import iom_dtm_newsletter, newsletter_mailbox
from clear_pipeline.providers.llm import UnusableResponseError
from clear_pipeline.providers.location import PlacedBy, Placement
from clear_pipeline.providers.newsletter_mailbox import FolderBatch
from tests.test_gx_pipeline import FakeS3

SENDER = "newsletter@displacement.example"
L0 = [
    {"id": "loc-ss", "name": "South Sudan", "level": 0, "pCode": "SS"},
    {"id": "loc-sd", "name": "Sudan", "level": 0, "pCode": "SD"},
]
SUBJECT = "DTM Sudan Flash Alert: Testville (Sample village), North State (Update 002)"
PARAGRAPH = (
    "Between 7 and 8 December 2026, DTM field teams estimated that an additional 1,185 individuals were displaced "
    "from Sample village in Testville locality, North State due to heightened insecurity. Individuals were reportedly "
    "displaced to locations in Otherville locality, South State. This follows a previously reported incident on "
    "6 December 2026."
)
DISPLACEMENT = {
    "start_date": "2026-12-07",
    "end_date": "2026-12-08",
    "individuals": 1185,
    "households": None,
    "is_additional": True,
    "origin": "Sample village in Testville locality, North State",
    "destinations": ["Otherville locality, South State"],
    "causes": ["heightened insecurity"],
    "source_text": PARAGRAPH,
}
EARLY_WARNING = {"email_type": "EARLY_WARNING", "displacements": [DISPLACEMENT]}
FOCUSED = {"email_type": "FOCUSED", "displacements": []}
OTHER = {"email_type": "OTHER", "displacements": []}


def _eml(
    subject: str = SUBJECT, campaign: str | None = "mailchimpabc123.0011223344", uid: int = 1, extra: str = "",
    paragraph: str = PARAGRAPH,
) -> bytes:
    msg = EmailMessage()
    msg["Authentication-Results"] = "mx.example; dkim=pass header.d=displacement.example"
    msg["Received"] = "by mx.example; Wed, 09 Dec 2026 18:00:00 +0000"
    msg["From"] = SENDER
    msg["Subject"] = subject
    msg["Date"] = "Wed, 09 Dec 2026 17:17:40 +0000"
    msg["Message-ID"] = f"<synthetic-{uid}@displacement.example>"
    if campaign:
        msg["X-Campaign"] = campaign
    msg.set_content("plain")
    body = paragraph.replace("previously reported incident", '<a href="https://x.example">previously reported incident</a>')
    msg.add_alternative(f"<html><body><p>Early Warning</p><p>{body}</p><p>{extra}</p><p>Disclaimer.</p></body></html>", subtype="html")
    return msg.as_bytes()


class FakeLLM:
    def __init__(self, answer: dict | Exception):
        self.answer = answer
        self.calls = 0

    def complete_structured(self, *, schema, **_):
        self.calls += 1
        if isinstance(self.answer, Exception):
            raise self.answer
        return schema.model_validate(self.answer)


class Harness:
    def __init__(self, tmp_path, fake_redis):
        self.warehouse = f"file://{tmp_path / 'warehouse'}"
        self.catalog_uri = f"sqlite:///{tmp_path / 'catalog.db'}"
        self.s3 = FakeS3()
        self.redis = fake_redis
        self.created: list[dict] = []
        self.calls = 0

    def _create(self, data):
        self.created.append(data)
        return {"id": f"sig-{len(self.created)}", **data}

    def run(self, *emails: bytes, answer: dict | Exception, replay: bool = False) -> dg.ExecuteInProcessResult:
        llm = FakeLLM(answer)
        defs_list = build_gx_source_assets(IomDtmNewsletterGXSource())
        assets = [d for d in defs_list if isinstance(d, (dg.AssetsDefinition, dg.AssetChecksDefinition))]
        batch = FolderBatch(7, list(enumerate(emails, start=1)))
        config = {"ops": {"iom_dtm_newsletter_bronze": {"config": {"replay": True}}}} if replay else None
        with (
            patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=self.s3),
            patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", self.warehouse),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", self.catalog_uri),
            patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=self._create),
            patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as classify,
            patch.object(sources, "get_source_id_by_name", return_value="src-dtm"),
            patch.object(sources, "get_locations_by_level", return_value=L0),
            patch.object(sources.settings, "iom_dtm_newsletter_allowed_senders", SENDER),
            patch.object(newsletter_mailbox, "fetch_after", return_value=batch),
            patch.object(newsletter_mailbox, "_redis", self.redis),
            patch.object(iom_dtm_newsletter, "make_llm_provider", return_value=llm),
        ):
            classify.return_value.relevance = 0.9
            classify.return_value.type_level_2 = "conflict"
            classify.return_value.disaster_types = ["cv"]
            result = dg.materialize(assets, run_config=config, raise_on_error=False)
        self.calls += llm.calls
        return result

    def quarantine_reasons(self) -> list[str]:
        return [
            json.loads(v)["reason"] for k, v in self.s3.objects.items()
            if k.startswith("quarantine/iom_dtm_newsletter/") and k.endswith(".meta.json")
        ]


@pytest.fixture
def h(tmp_path, fake_redis):
    return Harness(tmp_path, fake_redis)


def test_an_early_warning_becomes_one_signal(h):
    assert h.run(_eml(), answer=EARLY_WARNING).success
    (signal,) = h.created
    assert signal["externalId"] == "iom_dtm_newsletter:0011223344:1"
    assert signal["url"] == "https://us4.campaign-archive.com/?u=abc123&id=0011223344"
    assert (signal["title"], signal["description"]) == (SUBJECT, PARAGRAPH)
    assert signal["publishedAt"] == "2026-12-09T17:17:40+00:00"
    assert (signal["startDate"], signal["endDate"]) == ("2026-12-07", "2026-12-08")
    assert signal["countryIds"] == ["loc-sd"]
    assert signal["rawData"]["displacement"] == DISPLACEMENT
    assert h.quarantine_reasons() == []


def test_two_causes_in_different_places_are_both_kept(h):
    causes = ["heightened insecurity", "a previously reported incident"]
    assert h.run(_eml(), answer={**EARLY_WARNING, "displacements": [{**DISPLACEMENT, "causes": causes}]}).success
    (signal,) = h.created
    assert signal["rawData"]["displacement"]["causes"] == causes


def test_the_same_newsletter_received_twice_has_one_signal_id(h):
    h.run(_eml(uid=1), answer=EARLY_WARNING)
    h.run(_eml(uid=2), answer=EARLY_WARNING)
    assert {signal["externalId"] for signal in h.created} == {"iom_dtm_newsletter:0011223344:1"}


@pytest.mark.parametrize(("subject", "reason"), [
    ("DTM Sudan Focused Flash Alert: Test Region (update 09)", "email type FOCUSED is not handled"),
    ("DTM Sudan Cross-Border Monitoring Report (7)", "email type OTHER is not handled"),
])
def test_another_type_is_quarantined_before_the_model(h, subject, reason):
    assert not h.run(_eml(subject), answer=EARLY_WARNING).success
    (stored,) = h.quarantine_reasons()
    assert reason in stored
    assert h.calls == 0
    assert h.created == []


@pytest.mark.parametrize(("answer", "reason"), [
    (OTHER, "email type OTHER is not handled"),
    (FOCUSED, "read as FOCUSED, but the subject is"),
    ({**EARLY_WARNING, "displacements": [DISPLACEMENT, DISPLACEMENT]}, "expected one displacement, got 2"),
    ({**EARLY_WARNING, "displacements": []}, "expected one displacement, got 0"),
    (UnusableResponseError("no usable answer"), "no usable answer"),
])
def test_an_email_we_do_not_handle_is_quarantined(h, answer, reason):
    assert not h.run(_eml(), answer=answer).success
    (stored,) = h.quarantine_reasons()
    assert reason in stored
    assert h.created == []


@pytest.mark.parametrize(("change", "reason"), [
    ({"individuals": 1186}, "individuals 1186, but the email states [1185]"),
    ({"individuals": None}, "no number of people or households"),
    ({"individuals": 2026}, "individuals 2026, but the email states [1185]"),
    ({"individuals": None, "households": 1185}, "individuals None, but the email states [1185]"),
    ({"households": 200}, "households 200, but the email states []"),
    ({"source_text": "An invented sentence about 1,185 individuals."}, "not verbatim"),
    ({"origin": "Elsewhere"}, "origin 'Elsewhere' is not in source_text"),
    ({"origin": " "}, "no origin"),
    ({"causes": ["heightened insecurity", "floods"]}, "causes 'floods' is not in source_text"),
    ({"destinations": ["Elsewhere"]}, "destinations 'Elsewhere' is not in source_text"),
    ({"start_date": "2026-12-05", "end_date": None}, "but the email states [(7, 12, 2026), (8, 12, 2026)]"),
    ({"start_date": "2026-12-08", "end_date": "2026-12-07"}, "before it starts"),
    ({"start_date": "2027-12-07", "end_date": None}, "does not fit an email sent on"),
    ({"start_date": None}, "has no start date"),
    ({"start_date": None, "end_date": None}, "but the email states [(7, 12, 2026), (8, 12, 2026)]"),
    ({"end_date": None}, "but the email states [(7, 12, 2026), (8, 12, 2026)]"),
    ({"start_date": "2026-12-06", "end_date": None}, "but the email states [(7, 12, 2026), (8, 12, 2026)]"),
    ({"start_date": "2026-11-07", "end_date": "2026-11-08"}, "but the email states [(7, 12, 2026), (8, 12, 2026)]"),
])
def test_an_answer_the_email_does_not_support_is_quarantined(h, change, reason):
    answer = {**EARLY_WARNING, "displacements": [{**DISPLACEMENT, **change}]}
    assert not h.run(_eml(), answer=answer).success
    (stored,) = h.quarantine_reasons()
    assert reason in stored
    assert h.created == []


def test_a_second_displacement_the_model_missed_is_quarantined(h):
    extra = "On 8 December 2026, 300 individuals were displaced from Thirdville locality due to floods."
    assert not h.run(_eml(extra=extra), answer=EARLY_WARNING).success
    (stored,) = h.quarantine_reasons()
    assert "individuals 1185, but the email states [300, 1185]" in stored
    assert h.created == []


@pytest.mark.parametrize("extra", [
    "On 8 December 2026, 300 newly displaced people arrived in Thirdville locality.",
    "On 8 December 2026, 300 residents left Thirdville locality.",
    "On 8 December 2026, 300 internally displaced persons left Thirdville locality.",
    "On 8 December 2026, Two hundred people left Thirdville locality.",
    "On 8 December 2026, Thirteen families fled Thirdville locality.",
    "On 8 December 2026, Fourteen families fled Thirdville locality.",
    "On 8 December 2026, Sixteen families fled Thirdville locality.",
    "On 8 December 2026, Seventeen families fled Thirdville locality.",
    "On 8 December 2026, Eighteen families fled Thirdville locality.",
    "On 8 December 2026, Nineteen families fled Thirdville locality.",
    "On 8 December 2026, Zero families fled Thirdville locality.",
    "On 8 December 2026, (300) individuals fled Thirdville locality.",
    "On 8 December 2026, 1,185 individuals were displaced from Thirdville locality due to floods.",
    "On 8 December 2026, 1,185 thousand people left Thirdville locality.",
    "On 8 December 2026, hundreds of families left Thirdville locality.",
])
def test_a_number_of_people_besides_the_answer_is_quarantined(h, extra):
    assert not h.run(_eml(extra=extra), answer=EARLY_WARNING).success
    (stored,) = h.quarantine_reasons()
    assert "individuals 1185, but the email states" in stored or "households None, but the email states" in stored
    assert h.created == []


@pytest.mark.parametrize("number", ["between 1,000 and 1,185 individuals", "1,000-1,185 individuals"])
def test_a_range_of_people_is_quarantined(h, number):
    paragraph = PARAGRAPH.replace("an additional 1,185 individuals", number)
    answer = {**EARLY_WARNING, "displacements": [{**DISPLACEMENT, "source_text": paragraph}]}
    assert not h.run(_eml(paragraph=paragraph), answer=answer).success
    (stored,) = h.quarantine_reasons()
    assert "individuals 1185, but the email states" in stored


def test_people_and_households_in_one_sentence_are_both_read(h):
    paragraph = PARAGRAPH.replace("1,185 individuals", "1,185 individuals (237 households)")
    answer = {**EARLY_WARNING, "displacements": [{**DISPLACEMENT, "households": 237, "source_text": paragraph}]}
    assert h.run(_eml(paragraph=paragraph), answer=answer).success


@pytest.mark.parametrize(("dates", "start", "end"), [
    ("Between 5, 6 and 7 December 2026", "2026-12-05", "2026-12-07"),
    ("On December 7, 2026", "2026-12-07", None),
    ("On December 7", "2026-12-07", None),
    ("On 7 Dec 2026", "2026-12-07", None),
    ("Between 30 November and 2 December 2026", "2026-11-30", "2026-12-02"),
])
def test_a_date_written_another_way_is_read(h, dates, start, end):
    paragraph = PARAGRAPH.replace("Between 7 and 8 December 2026", dates)
    answer = {**EARLY_WARNING, "displacements": [
        {**DISPLACEMENT, "start_date": start, "end_date": end, "source_text": paragraph},
    ]}
    assert h.run(_eml(paragraph=paragraph), answer=answer).success, h.quarantine_reasons()


@pytest.mark.parametrize(("dates", "start", "end"), [
    ("Between 7 and 8 December 2025", "2026-12-07", "2026-12-08"),
    ("Between 5, 6 and 7 December 2026", "2026-12-06", "2026-12-07"),
    ("On December 7, 2026", None, None),
    ("On 7 Dec", None, None),
])
def test_a_date_the_email_does_not_state_is_quarantined(h, dates, start, end):
    paragraph = PARAGRAPH.replace("Between 7 and 8 December 2026", dates)
    answer = {**EARLY_WARNING, "displacements": [
        {**DISPLACEMENT, "start_date": start, "end_date": end, "source_text": paragraph},
    ]}
    assert not h.run(_eml(paragraph=paragraph), answer=answer).success
    (stored,) = h.quarantine_reasons()
    assert "but the email states" in stored


def test_a_date_in_a_sentence_the_model_left_out_is_quarantined(h):
    stated, rest = PARAGRAPH.split(", DTM field teams estimated that ", 1)
    sentence = f"DTM field teams estimated that {rest}"
    paragraph = f"{stated}, the displacement began. {sentence}"
    answer = {**EARLY_WARNING, "displacements": [
        {**DISPLACEMENT, "start_date": None, "end_date": None, "source_text": sentence},
    ]}
    assert not h.run(_eml(paragraph=paragraph), answer=answer).success
    (stored,) = h.quarantine_reasons()
    assert "but the email states [(7, 12, 2026), (8, 12, 2026)]" in stored


def test_a_date_before_the_word_previous_counts(h):
    paragraph = PARAGRAPH.replace("heightened insecurity.", "heightened insecurity, after a previous attack.")
    answer = {**EARLY_WARNING, "displacements": [{**DISPLACEMENT, "source_text": paragraph}]}
    assert h.run(_eml(paragraph=paragraph), answer=answer).success, h.quarantine_reasons()


def test_a_notice_between_two_sentences_is_left_out(h):
    first, rest = PARAGRAPH.split(" Individuals were", 1)
    paragraph = f"{first} Monitoring notice. Individuals were{rest}"
    answer = {**EARLY_WARNING, "displacements": [{**DISPLACEMENT}]}
    assert h.run(_eml(paragraph=paragraph), answer=answer).success, h.quarantine_reasons()


@pytest.mark.parametrize("campaign", [None, "not-a-campaign"])
def test_an_email_without_a_campaign_id_is_quarantined_before_the_model(h, campaign):
    assert not h.run(_eml(campaign=campaign), answer=EARLY_WARNING).success
    (stored,) = h.quarantine_reasons()
    assert "holds no Mailchimp campaign id" in stored
    assert h.calls == 0


def test_a_quarantined_email_becomes_a_signal_on_replay(h):
    h.run(_eml(), answer=OTHER)
    assert h.run(answer=EARLY_WARNING, replay=True).success
    assert [signal["externalId"] for signal in h.created] == ["iom_dtm_newsletter:0011223344:1"]
    assert h.quarantine_reasons() == []


def test_the_drain_locates_the_signal_from_its_subject_inside_sudan():
    connector = IomDtmNewsletterConnector()
    created = {
        "id": "sig-1", "externalId": "iom_dtm_newsletter:0011223344:1", "title": SUBJECT, "description": PARAGRAPH,
        "publishedAt": "2026-12-09T17:17:40+00:00", "countries": [{"id": "loc-sd", "name": "Sudan", "pCode": "SD"}],
    }
    with patch.object(connectors, "locate_from_text", return_value=Placement("loc-x", PlacedBy.AREA_CHOSEN)) as locate:
        connector.locate(connector.project(connector.parse(_eml()), created))
    locate.assert_called_once_with(SUBJECT, None, "Sudan", country_code="sd", plan=False)


def test_the_drain_knows_the_source_and_scores_its_severity():
    assert isinstance(CONNECTORS_BY_SOURCE["iom-dtm-newsletter"], IomDtmNewsletterConnector)
    assert "iom-dtm-newsletter" in stages._drain_time_severity_sources()
