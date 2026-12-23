import hashlib
import io

import dagster as dg
import httpx
from PIL import Image

from clear_pipeline.defs.gx_pipeline.factory import GX_RETRY_POLICY
from clear_pipeline.defs.gx_pipeline.mailbox_pdf import RenderFailed, render_pdf, web_image_urls
from clear_pipeline.defs.gx_pipeline.sources import GX_SOURCES, MailboxGXSource
from clear_pipeline.defs.run_limits import max_runtime_tags
from clear_pipeline.defs.signals import lake
from clear_pipeline.signals.config import settings

MAX_IMAGE_BYTES = 5_000_000
IMAGE_TIMEOUT_SECONDS = 20
IMAGE_TYPES = {"PNG": "image/png", "JPEG": "image/jpeg", "GIF": "image/gif"}
GONE_STATUSES = {404, 410}


class ImageMissing(Exception):
    ...


class HostDown(Exception):
    ...


def download_image(url: str) -> tuple[bytes, str]:
    try:
        with httpx.stream("GET", url, timeout=IMAGE_TIMEOUT_SECONDS, follow_redirects=False) as response:
            if response.status_code in GONE_STATUSES:
                raise ImageMissing(f"HTTP {response.status_code}")
            if response.status_code != 200:
                raise HostDown(f"HTTP {response.status_code}")
            body = bytearray()
            for chunk in response.iter_bytes():
                body += chunk
                if len(body) > MAX_IMAGE_BYTES:
                    raise ImageMissing(f"larger than {MAX_IMAGE_BYTES} bytes")
    except httpx.HTTPError as e:
        raise HostDown(f"{type(e).__name__}: {e}") from e
    try:
        with Image.open(io.BytesIO(body)) as opened:
            image_type = IMAGE_TYPES.get(opened.format or "")
            opened.verify()
    except Exception as e:
        raise ImageMissing("not an image") from e
    if image_type is None:
        raise ImageMissing("not a PNG, JPEG or GIF image")
    return bytes(body), image_type


def _stored_images(s3, bucket: str, raw_key: str) -> dict[str, tuple[str, str]]:
    keys = lake.list_keys(s3, bucket, lake.files_prefix(raw_key))
    files = {key.rsplit(".", 1)[0]: key for key in keys if not key.endswith(".meta.json")}
    stored = {}
    for key in keys:
        if key.endswith(".meta.json") and key.removesuffix(".meta.json") in files:
            meta = lake.read_json(s3, bucket, key) or {}
            if meta.get("sourceUrl"):
                stored[meta["sourceUrl"]] = (meta["contentType"], files[key.removesuffix(".meta.json")])
    return stored


def build_email_pdf_defs(source: MailboxGXSource) -> list:
    src = source.source
    raw_prefix, pdf_prefix = f"raw/{src}/", f"{src}/pdfs/"

    def pdf_key(raw_key: str) -> str:
        return f"{pdf_prefix}{raw_key.removeprefix(raw_prefix).removesuffix('.eml')}.pdf"

    def emails_without_pdf(s3, bucket: str) -> list[str]:
        with_pdf = set(lake.list_keys(s3, bucket, pdf_prefix))
        return [
            key for key in lake.list_keys(s3, bucket, raw_prefix)
            if key.endswith(".eml") and not lake.is_file_key(key) and pdf_key(key) not in with_pdf
        ]

    def images(context, s3, bucket: str, raw_key: str, raw: bytes) -> tuple[dict[str, tuple[str, bytes]], int, bool]:
        stored = _stored_images(s3, bucket, raw_key)
        found: dict[str, tuple[str, bytes]] = {}
        missing, down = 0, False
        for url in web_image_urls(raw, source.pdf_image_hosts, source.pdf_left_out_ids):
            if url in stored:
                image_type, key = stored[url]
                found[url] = (image_type, lake.read_raw(s3, bucket, key))
                continue
            try:
                content, image_type = download_image(url)
            except ImageMissing as e:
                context.log.warning("[%s pdf] image of %s left out of the PDF (%s): %s", src, raw_key, e, url)
                missing += 1
                continue
            except HostDown as e:
                context.log.warning("[%s pdf] image of %s not downloaded, PDF tried again later (%s): %s", src, raw_key, e, url)
                down = True
                continue
            lake.write_file(
                s3, bucket, raw_key, content, sha256=hashlib.sha256(content).hexdigest(), filename=None,
                content_type=image_type, meta={"emailSha256": raw_key.rsplit("/", 1)[-1].removesuffix(".eml"), "sourceUrl": url},
            )
            found[url] = (image_type, content)
        return found, missing, down

    @dg.asset(
        name=f"{src}_pdf",
        group_name=f"{src}_gx",
        deps=[f"{src}_bronze"],
        description=(
            f"Render as a PDF, under S3 {pdf_prefix}, each {src} email in bronze that has no PDF yet. "
            "It has its own job, so it never holds the Signals. "
            "An email that cannot be rendered, or whose image host is down, is logged, counted and tried again by the next run."
        ),
        retry_policy=GX_RETRY_POLICY,
        check_specs=[
            dg.AssetCheckSpec(
                name="pdf_complete", asset=f"{src}_pdf",
                description="Warns when an email in bronze still has no PDF after this run.",
            ),
            dg.AssetCheckSpec(
                name="images_complete", asset=f"{src}_pdf",
                description="Warns when an image of an email could not be downloaded: its host is down or it is not found.",
            ),
        ],
    )
    def _pdf(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        s3, bucket = lake.s3_client(), settings.s3_bucket
        rendered = failed = waiting = images_missing = 0
        for raw_key in emails_without_pdf(s3, bucket):
            raw = lake.read_raw(s3, bucket, raw_key)
            found, missing, down = images(context, s3, bucket, raw_key, raw)
            images_missing += missing
            if down:
                waiting += 1
                continue
            try:
                pdf = render_pdf(raw, found, source.pdf_left_out_ids)
            except RenderFailed as e:
                context.log.error("[%s pdf] no PDF for %s: %s", src, raw_key, e)
                failed += 1
                continue
            lake.write_raw(s3, bucket, pdf_key(raw_key), pdf, "application/pdf")
            rendered += 1
        return dg.MaterializeResult(
            metadata={"rendered": rendered, "failed": failed, "waiting_for_images": waiting, "images_missing": images_missing},
            check_results=[
                dg.AssetCheckResult(
                    check_name="pdf_complete", passed=failed + waiting == 0, severity=dg.AssetCheckSeverity.WARN,
                    metadata={"failed": failed, "waiting_for_images": waiting},
                ),
                dg.AssetCheckResult(
                    check_name="images_complete", passed=waiting + images_missing == 0, severity=dg.AssetCheckSeverity.WARN,
                    metadata={"waiting_for_images": waiting, "images_missing": images_missing},
                ),
            ],
        )

    job = dg.define_asset_job(name=f"{src}_pdf_job", selection=[_pdf], tags=max_runtime_tags(3000))
    schedule = dg.ScheduleDefinition(
        name=f"{src}_pdf_schedule",
        job=job,
        cron_schedule="23 * * * *",
        execution_timezone="UTC",
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )
    return [_pdf, job, schedule]


EMAIL_PDF_DEFS = {
    source.source: build_email_pdf_defs(source) for source in GX_SOURCES if isinstance(source, MailboxGXSource)
}

for _src, (_asset, _job, _schedule) in EMAIL_PDF_DEFS.items():
    globals()[f"{_src}_pdf"], globals()[f"{_src}_pdf_job"], globals()[f"{_src}_pdf_schedule"] = _asset, _job, _schedule

del _src, _asset, _job, _schedule
