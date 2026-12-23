import email
import io
import socket
from email import policy
from unittest.mock import patch

import pdfplumber
import pytest

from clear_pipeline.defs.gx_pipeline import mailbox_pdf
from clear_pipeline.defs.gx_pipeline.mailbox_pdf import RenderFailed, message_pdf, render_pdf, web_image_urls
from tests.test_inso_gx import _eml
from tests.test_mailbox_gx import _email, _png

FONT_FEATURES = "font-feature-settings:" + ",".join(f'"ss{i:02d}" 1' for i in range(1, 31))


@pytest.fixture
def pango():
    try:
        import weasyprint  # noqa: F401
    except OSError:
        pytest.skip("weasyprint needs the Pango system library")


def test_the_render_process_returns_the_pdf(pango):
    assert _read(render_pdf(_email("<p>Body</p>"))) == ("Body", 0)


@pytest.mark.parametrize("spacing", ["letter-spacing:3px", "word-spacing:3px"])
def test_an_email_that_crashes_pango_stops_only_its_render_process(pango, spacing):
    html = f"<p style='{FONT_FEATURES};{spacing}'>aa bb cc</p>"
    try:
        assert _read(render_pdf(_email(html))) == ("aa bb cc", 0)
    except RenderFailed as e:
        assert str(e).startswith("exit status -")


def test_a_failed_render_gives_its_reason(pango):
    with pytest.raises(RenderFailed, match="exit status 1: ValueError: no text/html or text/plain part"):
        render_pdf(b"From: a@b.example\nContent-Type: image/png\n\nx")


def test_the_render_process_shows_the_downloaded_images(pango):
    url = "https://mcusercontent.com/abc/map.png"
    raw = _email(f'<p>Body</p><img src="{url}">')
    assert _read(render_pdf(raw, {url: ("image/png", _png(64, 42))})) == ("Body", 1)


def test_a_web_image_that_was_not_downloaded_is_left_out(pango):
    raw = _email('<p>Body</p><img src="https://mcusercontent.com/abc/map.png">')
    with patch.object(socket, "create_connection") as connect:
        assert _read(message_pdf(raw, {})) == ("Body", 0)
    connect.assert_not_called()


def test_only_the_original_email_of_an_outlook_forward_is_shown(pango):
    html = (
        "<div>Forwarder note</div><div id='mail-editor-reference-message-container'>"
        "<div><b>From:</b> sender<br><b>To:</b> forwarder</div>"
        "<div id='mail-editor-reference-message-body'><p>Original <b>report</b></p><table><tr><td>cell</td></tr></table></div>"
        "</div>"
    )
    assert _read(message_pdf(_email(html))) == ("Original report\ncell", 0)


def test_the_web_images_are_the_https_ones_of_the_given_hosts_once_each():
    html = (
        '<img src="https://mcusercontent.com/a.png"><img src="https://mcusercontent.com/a.png">'
        '<img src="http://mcusercontent.com/b.png"><img src="https://us.list-manage.com/open">'
        '<img src="https://mcusercontent.com.evil.example/c.png"><img src="cid:x">'
    )
    assert web_image_urls(_email(html), frozenset({"mcusercontent.com"})) == ["https://mcusercontent.com/a.png"]
    assert web_image_urls(_email(html), frozenset()) == []


def test_the_left_out_parts_are_not_shown_and_their_images_are_not_downloaded(pango):
    html = (
        '<p>Body</p><img src="https://mcusercontent.com/a.png">'
        '<table class="mcnFollowBlock x"><tr><td>Follow us<img src="https://mcusercontent.com/facebook.png"><br></td></tr></table>'
        '<div id="canspamBarWrapper">Our address</div><p>After</p>'
    )
    left_out = frozenset({".mcnFollowBlock", "#canspamBarWrapper"})
    assert web_image_urls(_email(html), frozenset({"mcusercontent.com"}), left_out) == ["https://mcusercontent.com/a.png"]
    assert _read(message_pdf(_email(html), left_out=left_out)) == ("Body\nAfter", 0)


def test_a_render_that_hangs_is_stopped():
    with patch.object(mailbox_pdf, "RENDER_TIMEOUT_SECONDS", 0.01), pytest.raises(RenderFailed, match="stopped after"):
        render_pdf(_email("<p>Body</p>"))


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
