import hashlib
import json
from typing import cast
from unittest.mock import patch

import dagster as dg
import pytest

from clear_pipeline.defs.gx_pipeline import inso_pdf, sources
from clear_pipeline.defs.gx_pipeline.mailbox_pdf import RenderFailed
from clear_pipeline.providers import clear_api
from tests.test_inso_gx import L0, Harness, _eml

PIPELINE_COUNTRIES = [{"name": "Sudan", "iso3": "SDN", "pcode": "SD"}]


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
            raise RenderFailed("stopped after 60 seconds")
        return b"%PDF-" + raw

    with (
        patch.object(inso_pdf.lake, "s3_client", return_value=h.s3),
        patch.object(inso_pdf.settings, "s3_bucket", "test-bucket"),
        patch.object(sources, "get_locations_by_level", return_value=L0),
        patch.object(clear_api, "get_pipeline_countries", return_value=countries),
        patch.object(inso_pdf, "render_pdf", side_effect=render),
    ):
        result = cast(dg.MaterializeResult, inso_pdf.inso_pdf(dg.build_asset_context()))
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
    with patch.object(inso_pdf, "render_pdf", side_effect=AssertionError("the Signals wait for no PDF")):
        assert h.run().success
    assert len(h.created) == 1
    assert _pdfs(h) == {}


def test_the_schedule_is_off_until_a_person_turns_it_on():
    assert inso_pdf.inso_pdf_schedule.default_status is dg.DefaultScheduleStatus.STOPPED
