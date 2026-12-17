import email
import io
import socket
from email import policy
from unittest.mock import patch

import pdfplumber
import pytest

from clear_pipeline.defs.gx_pipeline.mailbox_files import message_pdf
from tests.test_inso_gx import _eml
from tests.test_mailbox_gx import _email, _png


@pytest.fixture(autouse=True)
def _needs_pango():
    try:
        import weasyprint  # noqa: F401
    except OSError:
        pytest.skip("weasyprint needs the Pango system library")


def _read(pdf: bytes) -> tuple[str, int]:
    with pdfplumber.open(io.BytesIO(pdf)) as opened:
        return "\n".join(page.extract_text() for page in opened.pages), sum(len(page.images) for page in opened.pages)


def test_the_pdf_shows_the_html_body_and_its_embedded_image():
    raw = _email('<p>Synthetic body</p><img src="cid:map@x">', inline=[("map.png", "map@x", _png(64, 42))])
    assert _read(message_pdf(raw)) == ("Synthetic body", 1)


def test_the_pdf_follows_the_html_attributes_and_the_screen_styles():
    html = (
        "<style>@media screen { .print { display: none } }</style>"
        '<table bgcolor="#ff0000"><tr><td>Body</td></tr></table><p class="print">Print only</p>'
    )
    with pdfplumber.open(io.BytesIO(message_pdf(_email(html)))) as opened:
        (page,) = opened.pages
        assert page.extract_text() == "Body"
        assert (1, 0, 0) in {rect["non_stroking_color"] for rect in page.rects}


def test_an_image_of_an_attached_email_does_not_replace_the_image_of_the_email():
    message = email.message_from_bytes(
        _email('<img src="cid:map@x">', inline=[("map.png", "map@x", _png(64, 42))]), policy=policy.default,
    )
    attached = _email('<img src="cid:map@x">', inline=[("map.png", "map@x", _png(200, 100))])
    message.add_attachment(email.message_from_bytes(attached, policy=policy.default))
    with pdfplumber.open(io.BytesIO(message_pdf(message.as_bytes()))) as opened:
        assert [image["srcsize"] for page in opened.pages for image in page.images] == [(64, 42)]


def test_a_web_image_or_a_local_file_is_never_read(tmp_path):
    local = tmp_path / "local.png"
    local.write_bytes(_png(64, 42))
    html = f'<p>Body</p><img src="http://192.0.2.1/pixel.png"><img src="{local.as_uri()}">'
    with patch.object(socket, "create_connection") as connect:
        assert _read(message_pdf(_email(html))) == ("Body", 0)
    connect.assert_not_called()


def test_an_image_the_email_does_not_carry_leaves_the_text():
    assert _read(message_pdf(_email('<p>Body</p><img src="cid:missing@x">'))) == ("Body", 0)


def test_a_plain_text_email_keeps_its_lines_and_its_angle_brackets():
    raw = b"From: a@b.example\nContent-Type: text/plain; charset=utf-8\n\nfirst <b>\nsecond\n"
    assert _read(message_pdf(raw)) == ("first <b>\nsecond", 0)


@pytest.mark.parametrize("name", ["01_multi_incident", "09_alert", "11_alert_update_fr"])
def test_a_golden_email_renders_with_its_text(name):
    text, _ = _read(message_pdf(_eml(name)))
    assert "INFORMATION" in text.upper()
