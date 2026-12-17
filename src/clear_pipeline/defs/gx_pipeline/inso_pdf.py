import dagster as dg

from clear_pipeline.defs.gx_pipeline.factory import GX_RETRY_POLICY
from clear_pipeline.defs.gx_pipeline.mailbox_pdf import RenderFailed, render_pdf
from clear_pipeline.defs.run_limits import max_runtime_tags
from clear_pipeline.defs.signals import lake
from clear_pipeline.signals.config import settings

SOURCE = settings.inso_source_name
RAW_PREFIX = f"raw/{SOURCE}/"
PDF_PREFIX = f"{SOURCE}/pdfs/"


def _pdf_key(raw_key: str) -> str:
    return f"{PDF_PREFIX}{raw_key.removeprefix(RAW_PREFIX).removesuffix('.eml')}.pdf"


def _emails_without_pdf(s3, bucket: str) -> list[str]:
    with_pdf = set(lake.list_keys(s3, bucket, PDF_PREFIX))
    return [
        key for key in lake.list_keys(s3, bucket, RAW_PREFIX)
        if key.endswith(".eml") and not lake.is_file_key(key) and _pdf_key(key) not in with_pdf
    ]


@dg.asset(
    name=f"{SOURCE}_pdf",
    group_name=f"{SOURCE}_gx",
    deps=[f"{SOURCE}_bronze"],
    description=(
        f"Render as a PDF, under S3 {SOURCE}/pdfs/, each {SOURCE} email in bronze that has no PDF yet. "
        "It has its own job, so it never holds the Signals. "
        "An email that cannot be rendered is logged, counted and tried again by the next run."
    ),
    retry_policy=GX_RETRY_POLICY,
    check_specs=[dg.AssetCheckSpec(
        name="pdf_complete", asset=f"{SOURCE}_pdf",
        description="Warns when an email in bronze still has no PDF after this run.",
    )],
)
def inso_pdf(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    s3, bucket = lake.s3_client(), settings.s3_bucket
    rendered = failed = 0
    for raw_key in _emails_without_pdf(s3, bucket):
        try:
            pdf = render_pdf(lake.read_raw(s3, bucket, raw_key))
        except RenderFailed as e:
            context.log.error("[%s pdf] no PDF for %s: %s", SOURCE, raw_key, e)
            failed += 1
            continue
        lake.write_raw(s3, bucket, _pdf_key(raw_key), pdf, "application/pdf")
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
