import email
import hashlib
import io
import json
import socket
import subprocess
from email import policy
from typing import cast
from unittest.mock import patch

import dagster as dg
import pdfplumber
import pytest

from clear_pipeline.defs.gx_pipeline import mailbox_pdf, sources
from clear_pipeline.defs.gx_pipeline.mailbox_files import message_pdf
from clear_pipeline.providers import clear_api
from tests.test_inso_gx import L0, Harness, _eml
from tests.test_mailbox_gx import _email, _png

PIPELINE_COUNTRIES = [{"name": "Sudan", "iso3": "SDN", "pcode": "SD"}]
FONT_FEATURES = "font-feature-settings:" + ",".join(f'"ss{i:02d}" 1' for i in range(1, 31))


@pytest.fixture
def pango():
    try:
        import weasyprint  # noqa: F401
    except OSError:
        pytest.skip("weasyprint needs the Pango system library")


@pytest.fixture
def h(tmp_path, fake_redis):
    return Harness(tmp_path, fake_redis)


def _sha(name: str) -> str:
    return hashlib.sha256(_eml(name)).hexdigest()


def _pdfs(h) -> dict[str, bytes]:
    return {k: v for k, v in h.s3.objects.items() if k.startswith("inso/pdfs/")}


def _render_pdfs(h, *, unreadable: str | None = None, countries=PIPELINE_COUNTRIES) -> dict:
    def render(raw):
        if unreadable and raw == _eml(unreadable):
            raise subprocess.TimeoutExpired("render", 60)
        return b"%PDF-" + raw

    with (
        patch.object(mailbox_pdf.lake, "s3_client", return_value=h.s3),
        patch.object(mailbox_pdf.settings, "s3_bucket", "test-bucket"),
        patch.object(sources, "get_locations_by_level", return_value=L0),
        patch.object(clear_api, "get_pipeline_countries", return_value=countries),
        patch.object(mailbox_pdf, "render_pdf", side_effect=render),
    ):
        result = cast(dg.MaterializeResult, mailbox_pdf.mailbox_pdf(dg.build_asset_context()))
    counts = dict(result.metadata or {})
    (check,) = result.check_results or []
    assert (check.passed, check.severity) == (counts["failed"] == 0, dg.AssetCheckSeverity.WARN)
    return counts


@pytest.mark.parametrize("name, email_type", [
    ("02_single_incident", "report"),
    ("08_report_correction", "report-correction"),
    ("09_alert", "alert"),
    ("10_alert_update", "alert-update"),
    ("13_monthly_report", "monthly-report"),
])
def test_an_ingested_email_gets_a_pdf_under_its_country_and_type(h, name, email_type):
    h.folder.add(name)
    h.run()
    assert _render_pdfs(h) == {"rendered": 1, "failed": 0}
    assert _pdfs(h) == {f"inso/pdfs/sdn/{email_type}/{_sha(name)}/{_sha(name)}.pdf": b"%PDF-" + _eml(name)}


def test_an_email_that_cannot_be_rendered_is_tried_again_and_does_not_stop_the_others(h):
    h.folder.add("01_multi_incident", "02_single_incident")
    h.run()
    assert _render_pdfs(h, unreadable="01_multi_incident") == {"rendered": 1, "failed": 1}
    assert _render_pdfs(h) == {"rendered": 1, "failed": 0}
    assert len(_pdfs(h)) == 2


def test_an_email_from_a_country_outside_the_pipeline_countries_gets_no_pdf(h):
    h.folder.add("02_single_incident")
    h.run()
    assert _render_pdfs(h, countries=[]) == {"rendered": 0, "failed": 1}
    assert _pdfs(h) == {}


def test_an_email_extracted_twice_gets_one_pdf_from_the_newest_answer(h):
    h.folder.add("02_single_incident")
    h.run()
    ((key, answer),) = [(k, json.loads(v)) for k, v in h.s3.objects.items() if k.startswith("extracted/")]
    newer = key.rsplit("/", 1)[0] + "/0-newer.json"
    h.s3.put_object("test-bucket", newer, json.dumps({**answer, "email_type": "ALERT"}))
    assert _render_pdfs(h) == {"rendered": 1, "failed": 0}
    h.s3.put_object("test-bucket", key, json.dumps(answer))
    assert _render_pdfs(h) == {"rendered": 0, "failed": 0}
    assert list(_pdfs(h)) == [f"inso/pdfs/sdn/alert/{_sha('02_single_incident')}/{_sha('02_single_incident')}.pdf"]


def test_an_answer_that_does_not_fit_the_current_schema_is_counted_as_failed(h):
    h.folder.add("02_single_incident")
    h.run()
    (key,) = [k for k in h.s3.objects if k.startswith("extracted/")]
    h.s3.put_object("test-bucket", key, json.dumps({"email_type": "OLD_TYPE"}))
    assert _render_pdfs(h) == {"rendered": 0, "failed": 1}


def test_a_run_of_the_signals_renders_no_pdf(h):
    h.folder.add("02_single_incident")
    with patch.object(mailbox_pdf, "render_pdf", side_effect=AssertionError("the Signals wait for no PDF")):
        assert h.run().success
    assert len(h.created) == 1
    assert _pdfs(h) == {}


def test_the_schedule_is_off_until_a_person_turns_it_on():
    assert mailbox_pdf.mailbox_pdf_schedule.default_status is dg.DefaultScheduleStatus.STOPPED


def test_the_render_process_returns_the_pdf(pango):
    assert _read(mailbox_pdf.render_pdf(_email("<p>Body</p>"))) == ("Body", 0)


@pytest.mark.parametrize("spacing", ["letter-spacing:3px", "word-spacing:3px"])
def test_an_email_that_crashes_pango_stops_only_its_render_process(pango, spacing):
    html = f"<p style='{FONT_FEATURES};{spacing}'>aa bb cc</p>"
    try:
        assert _read(mailbox_pdf.render_pdf(_email(html))) == ("aa bb cc", 0)
    except subprocess.CalledProcessError as e:
        assert e.returncode < 0


def test_a_render_that_hangs_is_stopped():
    with patch.object(mailbox_pdf, "RENDER_TIMEOUT_SECONDS", 0.01), pytest.raises(subprocess.TimeoutExpired):
        mailbox_pdf.render_pdf(_email("<p>Body</p>"))


def _read(pdf: bytes) -> tuple[str, int]:
    with pdfplumber.open(io.BytesIO(pdf)) as opened:
        return "\n".join(page.extract_text() for page in opened.pages), sum(len(page.images) for page in opened.pages)


def test_the_pdf_shows_the_html_body_and_its_embedded_image(pango):
    raw = _email('<p>Synthetic body</p><img src="cid:map@x">', inline=[("map.png", "map@x", _png(64, 42))])
    assert _read(message_pdf(raw)) == ("Synthetic body", 1)


def test_the_pdf_follows_the_html_attributes_and_the_screen_styles(pango):
    html = (
        "<style>@media screen { .print { display: none } }</style>"
        '<table bgcolor="#ff0000"><tr><td>Body</td></tr></table><p class="print">Print only</p>'
    )
    with pdfplumber.open(io.BytesIO(message_pdf(_email(html)))) as opened:
        (page,) = opened.pages
        assert page.extract_text() == "Body"
        assert (1, 0, 0) in {rect["non_stroking_color"] for rect in page.rects}


def test_an_image_of_an_attached_email_does_not_replace_the_image_of_the_email(pango):
    message = email.message_from_bytes(
        _email('<img src="cid:map@x">', inline=[("map.png", "map@x", _png(64, 42))]), policy=policy.default,
    )
    attached = _email('<img src="cid:map@x">', inline=[("map.png", "map@x", _png(200, 100))])
    message.add_attachment(email.message_from_bytes(attached, policy=policy.default))
    with pdfplumber.open(io.BytesIO(message_pdf(message.as_bytes()))) as opened:
        assert [image["srcsize"] for page in opened.pages for image in page.images] == [(64, 42)]


def test_a_web_image_or_a_local_file_is_never_read(tmp_path, pango):
    local = tmp_path / "local.png"
    local.write_bytes(_png(64, 42))
    html = f'<p>Body</p><img src="http://192.0.2.1/pixel.png"><img src="{local.as_uri()}">'
    with patch.object(socket, "create_connection") as connect:
        assert _read(message_pdf(_email(html))) == ("Body", 0)
    connect.assert_not_called()


def test_an_image_the_email_does_not_carry_leaves_the_text(pango):
    assert _read(message_pdf(_email('<p>Body</p><img src="cid:missing@x">'))) == ("Body", 0)


def test_a_plain_text_email_keeps_its_lines_and_its_angle_brackets(pango):
    raw = b"From: a@b.example\nContent-Type: text/plain; charset=utf-8\n\nfirst <b>\nsecond\n"
    assert _read(message_pdf(raw)) == ("first <b>\nsecond", 0)


@pytest.mark.parametrize("name", ["01_multi_incident", "09_alert", "11_alert_update_fr"])
def test_a_golden_email_renders_with_its_text(name, pango):
    text, _ = _read(message_pdf(_eml(name)))
    assert "INFORMATION" in text.upper()
