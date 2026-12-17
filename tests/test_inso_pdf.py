import hashlib
from typing import cast
from unittest.mock import patch

import dagster as dg
import pytest

from clear_pipeline.defs.gx_pipeline import inso_pdf
from clear_pipeline.defs.gx_pipeline.mailbox_pdf import RenderFailed
from tests.test_inso_gx import Harness, _eml


@pytest.fixture
def h(tmp_path, fake_redis):
    return Harness(tmp_path, fake_redis)


def _sha(name: str) -> str:
    return hashlib.sha256(_eml(name)).hexdigest()


def _pdfs(h) -> dict[str, bytes]:
    return {k: v for k, v in h.s3.objects.items() if k.startswith("inso/pdfs/")}


def _render_pdfs(h, *, unreadable: str | None = None) -> dict:
    def render(raw):
        if unreadable and raw == _eml(unreadable):
            raise RenderFailed("stopped after 60 seconds")
        return b"%PDF-" + raw

    with (
        patch.object(inso_pdf.lake, "s3_client", return_value=h.s3),
        patch.object(inso_pdf.settings, "s3_bucket", "test-bucket"),
        patch.object(inso_pdf, "render_pdf", side_effect=render),
    ):
        result = cast(dg.MaterializeResult, inso_pdf.inso_pdf(dg.build_asset_context()))
    counts = dict(result.metadata or {})
    (check,) = result.check_results or []
    assert (check.passed, check.severity) == (counts["failed"] == 0, dg.AssetCheckSeverity.WARN)
    return counts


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
    assert _render_pdfs(h) == {"rendered": 1, "failed": 0}
    assert _pdfs(h) == {f"inso/pdfs/{day}/{_sha(name)}.pdf": b"%PDF-" + _eml(name)}
    assert _render_pdfs(h) == {"rendered": 0, "failed": 0}


def test_an_email_attached_to_an_email_gets_no_pdf(h):
    h.s3.put_object("test-bucket", "raw/inso/2026-10-14/abc/files/def.eml", b"attached")
    assert _render_pdfs(h) == {"rendered": 0, "failed": 0}


def test_an_email_that_cannot_be_rendered_is_tried_again_and_does_not_stop_the_others(h):
    h.folder.add("01_multi_incident", "02_single_incident")
    h.run()
    assert _render_pdfs(h, unreadable="01_multi_incident") == {"rendered": 1, "failed": 1}
    assert _render_pdfs(h) == {"rendered": 1, "failed": 0}
    assert len(_pdfs(h)) == 2


def test_a_run_of_the_signals_renders_no_pdf(h):
    h.folder.add("02_single_incident")
    with patch.object(inso_pdf, "render_pdf", side_effect=AssertionError("the Signals wait for no PDF")):
        assert h.run().success
    assert len(h.created) == 1
    assert _pdfs(h) == {}


def test_the_schedule_is_off_until_a_person_turns_it_on():
    assert inso_pdf.inso_pdf_schedule.default_status is dg.DefaultScheduleStatus.STOPPED
