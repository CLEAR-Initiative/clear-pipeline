import hashlib
from contextlib import contextmanager
from typing import cast
from unittest.mock import patch

import dagster as dg
import httpx
import pytest

from clear_pipeline.defs.gx_pipeline import email_pdf
from clear_pipeline.defs.gx_pipeline.email_pdf import EMAIL_PDF_DEFS, HostDown, ImageMissing, download_image
from clear_pipeline.defs.gx_pipeline.mailbox_pdf import RenderFailed
from tests.test_gx_pipeline import FakeS3
from tests.test_inso_gx import Harness, _eml
from tests.test_mailbox_gx import _email, _png

MAP = "https://mcusercontent.com/abc/images/map.png"
LOGO = "https://mcusercontent.com/abc/images/chart.png"
ICON = "https://cdn-images.mailchimp.com/icons/social-block-v2/color-facebook-48.png"
PIXEL = "https://us.list-manage.com/track/open.php?u=abc"
NEWSLETTER_KEY = "raw/iom_dtm_newsletter/2026-12-09/abc.eml"


@pytest.fixture
def h(tmp_path, fake_redis):
    return Harness(tmp_path, fake_redis)


def _sha(name: str) -> str:
    return hashlib.sha256(_eml(name)).hexdigest()


def _pdfs(s3, source: str = "inso") -> dict[str, bytes]:
    return {k: v for k, v in s3.objects.items() if k.startswith(f"{source}/pdfs/")}


def _materialize(s3, source: str = "inso", *, unreadable: bytes | None = None, images=None) -> dict:
    rendered_with: list[dict] = []

    def render(raw, found, left_out):
        if raw == unreadable:
            raise RenderFailed("stopped after 60 seconds")
        rendered_with.append(found)
        return b"%PDF-" + raw

    def download(url):
        outcome = (images or {})[url]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome, "image/png"

    with (
        patch.object(email_pdf.lake, "s3_client", return_value=s3),
        patch.object(email_pdf.settings, "s3_bucket", "test-bucket"),
        patch.object(email_pdf, "render_pdf", side_effect=render),
        patch.object(email_pdf, "download_image", side_effect=download),
    ):
        asset = EMAIL_PDF_DEFS[source][0]
        result = cast(dg.MaterializeResult, asset(dg.build_asset_context()))
    counts = {k: cast(int, v) for k, v in (result.metadata or {}).items()}
    checks = {c.check_name: c for c in result.check_results or []}
    assert {c.severity for c in checks.values()} == {dg.AssetCheckSeverity.WARN}
    assert checks["pdf_complete"].passed == (counts["failed"] + counts["waiting_for_images"] == 0)
    assert checks["images_complete"].passed == (counts["waiting_for_images"] + counts["images_missing"] == 0)
    return {**{k: v for k, v in counts.items() if v}, "rendered_with": rendered_with}


@pytest.mark.parametrize("name", [
    pytest.param("02_single_incident", id="report"),
    pytest.param("12_weekly_list", id="weekly-list"),
    pytest.param("05_missing_serial", id="quarantined-at-extract"),
    pytest.param("06_unknown_country", id="quarantined-at-silver"),
])
def test_each_email_in_bronze_gets_one_pdf_named_by_its_day_and_sha(h, name):
    h.folder.add(name)
    h.run()
    (raw_key,) = [k for k in h.s3.objects if k.startswith("raw/") and k.endswith(f"/{_sha(name)}.eml")]
    day = raw_key.split("/")[2]
    assert _materialize(h.s3) == {"rendered": 1, "rendered_with": [{}]}
    assert _pdfs(h.s3) == {f"inso/pdfs/{day}/{_sha(name)}.pdf": b"%PDF-" + _eml(name)}
    assert _materialize(h.s3) == {"rendered_with": []}


def test_an_email_attached_to_an_email_gets_no_pdf(h):
    h.s3.put_object("test-bucket", "raw/inso/2026-10-14/abc/files/def.eml", b"attached")
    assert _materialize(h.s3) == {"rendered_with": []}


def test_an_email_that_cannot_be_rendered_is_tried_again_and_does_not_stop_the_others(h):
    h.folder.add("01_multi_incident", "02_single_incident")
    h.run()
    assert _materialize(h.s3, unreadable=_eml("01_multi_incident"))["failed"] == 1
    assert _materialize(h.s3)["rendered"] == 1
    assert len(_pdfs(h.s3)) == 2


def test_a_run_of_the_signals_renders_no_pdf(h):
    h.folder.add("02_single_incident")
    with patch.object(email_pdf, "render_pdf", side_effect=AssertionError("the Signals wait for no PDF")):
        assert h.run().success
    assert len(h.created) == 1
    assert _pdfs(h.s3) == {}


def test_each_mailbox_source_has_a_pdf_schedule_that_is_off_until_a_person_turns_it_on():
    assert {src: defs[2].default_status for src, defs in EMAIL_PDF_DEFS.items()} == {
        "inso": dg.DefaultScheduleStatus.STOPPED, "iom_dtm_newsletter": dg.DefaultScheduleStatus.STOPPED,
    }


def _newsletter(s3, html: str) -> bytes:
    raw = _email(html)
    s3.put_object("test-bucket", NEWSLETTER_KEY, raw)
    return raw


def _stored_images(s3) -> dict[str, bytes]:
    return {k: v for k, v in s3.objects.items() if "/files/" in k and not k.endswith(".meta.json")}


def test_a_newsletter_image_from_mailchimp_is_stored_beside_the_email_and_shown_in_the_pdf():
    s3 = FakeS3()
    _newsletter(s3, (
        f'<img src="{MAP}"><img src="{LOGO}"><img src="{PIXEL}"><img src="{ICON}"><img src="https://example.org/x.png">'
        '<table class="mcnFollowBlock"><tr><td><img src="https://mcusercontent.com/abc/facebook.png"></td></tr></table>'
    ))
    result = _materialize(s3, "iom_dtm_newsletter", images={MAP: b"map", LOGO: b"logo"})
    assert result == {"rendered": 1, "rendered_with": [{MAP: ("image/png", b"map"), LOGO: ("image/png", b"logo")}]}
    assert sorted(_stored_images(s3).values()) == [b"logo", b"map"]
    assert list(_pdfs(s3, "iom_dtm_newsletter")) == ["iom_dtm_newsletter/pdfs/2026-12-09/abc.pdf"]


def test_an_image_host_that_is_down_holds_the_pdf_and_warns_until_the_next_run():
    s3 = FakeS3()
    _newsletter(s3, f'<img src="{MAP}"><img src="{LOGO}">')
    down = _materialize(s3, "iom_dtm_newsletter", images={MAP: b"map", LOGO: HostDown("ConnectTimeout")})
    assert down == {"waiting_for_images": 1, "rendered_with": []}
    assert _pdfs(s3, "iom_dtm_newsletter") == {}
    up = _materialize(s3, "iom_dtm_newsletter", images={LOGO: b"logo"})
    assert up == {"rendered": 1, "rendered_with": [{MAP: ("image/png", b"map"), LOGO: ("image/png", b"logo")}]}


def test_an_image_that_is_not_found_is_left_out_of_the_pdf_with_a_warning():
    s3 = FakeS3()
    _newsletter(s3, f'<img src="{MAP}"><img src="{LOGO}">')
    result = _materialize(s3, "iom_dtm_newsletter", images={MAP: ImageMissing("HTTP 404"), LOGO: b"logo"})
    assert result == {"rendered": 1, "images_missing": 1, "rendered_with": [{LOGO: ("image/png", b"logo")}]}


def test_an_inso_email_loads_no_web_image(h):
    h.s3.put_object("test-bucket", "raw/inso/2026-10-14/abc.eml", _email(f'<img src="{MAP}">'))
    assert _materialize(h.s3) == {"rendered": 1, "rendered_with": [{}]}


def _serve(status: int, body: bytes = b"", headers=None):
    @contextmanager
    def stream(*_, **kwargs):
        assert kwargs["follow_redirects"] is False
        yield httpx.Response(status, content=body, headers=headers)

    return patch.object(httpx, "stream", side_effect=stream)


def test_a_downloaded_image_must_be_a_png_jpeg_or_gif():
    with _serve(200, _png(4, 4)):
        assert download_image(MAP) == (_png(4, 4), "image/png")
    with _serve(200, b"<html>not an image</html>"), pytest.raises(ImageMissing, match="not an image"):
        download_image(MAP)


@pytest.mark.parametrize("status, error", [(404, ImageMissing), (410, ImageMissing), (503, HostDown), (301, HostDown)])
def test_a_download_reads_the_status_and_follows_no_redirect(status, error):
    with _serve(status, headers={"Location": "http://169.254.169.254/"}), pytest.raises(error, match=f"HTTP {status}"):
        download_image(MAP)


def test_a_download_stops_past_the_size_limit():
    with patch.object(email_pdf, "MAX_IMAGE_BYTES", 10), _serve(200, _png(4, 4)), pytest.raises(ImageMissing, match="larger"):
        download_image(MAP)


def test_a_host_that_cannot_be_reached_is_down():
    with patch.object(httpx, "stream", side_effect=httpx.ConnectTimeout("timed out")), pytest.raises(HostDown):
        download_image(MAP)
