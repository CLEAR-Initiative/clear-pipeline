import json

import dagster as dg

from clear_pipeline.defs.gx_pipeline.factory import GX_RETRY_POLICY
from clear_pipeline.defs.gx_pipeline.mailbox_pdf import RenderFailed, render_pdf
from clear_pipeline.defs.gx_pipeline.sources import InsoGXSource, Quarantined
from clear_pipeline.defs.run_limits import max_runtime_tags
from clear_pipeline.defs.signals import lake
from clear_pipeline.providers.kb_sources import paths
from clear_pipeline.signals.config import settings

SOURCE = settings.inso_source_name


def _answers_without_pdf(s3, bucket: str) -> dict[tuple[str, str], str]:
    with_pdf = {paths.pdf_report_id(key) for key in lake.list_keys(s3, bucket, f"{SOURCE}/pdfs/")}
    newest: dict[tuple[str, str], str] = {}
    for obj in sorted(lake.list_objects(s3, bucket, f"extracted/{SOURCE}/"), key=lambda o: (o["LastModified"], o["Key"])):
        day, email_sha = lake.revision_day_and_id(obj["Key"])
        if email_sha not in with_pdf:
            newest[day, email_sha] = obj["Key"]
    return newest


@dg.asset(
    name=f"{SOURCE}_pdf",
    group_name=f"{SOURCE}_gx",
    deps=[f"{SOURCE}_extract"],
    description=(
        f"Render as a PDF, under S3 {SOURCE}/pdfs/, each {SOURCE} email that has an LLM answer and no PDF yet. "
        "It has its own job, so it never holds the Signals. "
        "An email that cannot be rendered is logged, counted and tried again by the next run."
    ),
    retry_policy=GX_RETRY_POLICY,
    check_specs=[dg.AssetCheckSpec(
        name="pdf_complete", asset=f"{SOURCE}_pdf",
        description="Warns when an email with an LLM answer still has no PDF after this run.",
    )],
)
def inso_pdf(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    s3, bucket = lake.s3_client(), settings.s3_bucket
    source = InsoGXSource()
    raw_ext, _ = source.raw_format
    rendered = failed = 0
    for (day, email_sha), answer_key in _answers_without_pdf(s3, bucket).items():
        raw = lake.read_raw(s3, bucket, lake.raw_key(SOURCE, day, email_sha, ext=raw_ext))
        answer = json.loads(lake.read_raw(s3, bucket, answer_key))
        try:
            key = source.pdf_key(email_sha, answer)
            pdf = render_pdf(raw)
        except (Quarantined, RenderFailed) as e:
            context.log.error("[%s pdf] no PDF for email %s: %s", SOURCE, email_sha, e)
            failed += 1
            continue
        lake.write_raw(s3, bucket, key, pdf, "application/pdf")
        rendered += 1
    return dg.MaterializeResult(
        metadata={"rendered": rendered, "failed": failed},
        check_results=[dg.AssetCheckResult(
            check_name="pdf_complete", passed=failed == 0, severity=dg.AssetCheckSeverity.WARN,
            metadata={"failed": failed},
        )],
    )


inso_pdf_job = dg.define_asset_job(
    name=f"{SOURCE}_pdf_job", selection=[inso_pdf], tags=max_runtime_tags(3000),
)

inso_pdf_schedule = dg.ScheduleDefinition(
    name=f"{SOURCE}_pdf_schedule",
    job=inso_pdf_job,
    cron_schedule="23 * * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)
