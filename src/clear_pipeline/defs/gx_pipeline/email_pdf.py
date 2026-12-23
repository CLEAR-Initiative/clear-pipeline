import hashlib
import io
import warnings
from dataclasses import dataclass, field
from urllib.parse import urlsplit

import dagster as dg
import httpx
from PIL import Image

from clear_pipeline.defs.gx_pipeline.factory import GX_RETRY_POLICY
from clear_pipeline.defs.gx_pipeline.mailbox_pdf import RenderFailed, WebImage, render_pdf
from clear_pipeline.defs.gx_pipeline.sources import GX_SOURCES, MailboxGXSource
from clear_pipeline.defs.run_limits import max_runtime_tags
from clear_pipeline.defs.signals import lake
from clear_pipeline.providers.kb_sources import paths
from clear_pipeline.signals.config import settings

PDF_FORMAT_SLUG = "email"
MAX_IMAGE_BYTES = 5_000_000
MAX_IMAGE_PIXELS = 25_000_000
IMAGE_TIMEOUT_SECONDS = 20
IMAGE_TYPES = {"PNG": "image/png", "JPEG": "image/jpeg"}
GONE_STATUSES = {404, 410}


class ImageMissing(Exception):
    ...


class HostDown(Exception):
    ...


def download_image(url: str, hosts: frozenset[str]) -> WebImage:
    if urlsplit(url).scheme != "https" or urlsplit(url).hostname not in hosts:
        raise ImageMissing("not an https URL of an allowed host")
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
    return _fresh_copy(bytes(body))


def _fresh_copy(body: bytes) -> WebImage:
    with warnings.catch_warnings():
        warnings.simplefilter("error", Image.DecompressionBombWarning)
        try:
            with Image.open(io.BytesIO(body)) as opened:
                opened.verify()
            with Image.open(io.BytesIO(body)) as opened:
                image_type = IMAGE_TYPES.get(opened.format or "")
                if image_type is None:
                    raise ImageMissing("not a PNG or JPEG image")
                if opened.width * opened.height > MAX_IMAGE_PIXELS:
                    raise ImageMissing(f"more than {MAX_IMAGE_PIXELS} pixels")
                opened.load()
                fresh = io.BytesIO()
                opened.save(fresh, format=opened.format, **({"quality": "keep"} if opened.format == "JPEG" else {}))
        except ImageMissing:
            raise
        except (Image.DecompressionBombWarning, Image.DecompressionBombError) as e:
            raise ImageMissing(f"more than {MAX_IMAGE_PIXELS} pixels") from e
        except Exception as e:
            raise ImageMissing("not an image") from e
    return WebImage(image_type, fresh.getvalue())


@dataclass
class Images:
    found: dict[str, WebImage] = field(default_factory=dict)
    missing: int = 0
    host_down: bool = False


def _email_sha(raw_key: str) -> str:
    return raw_key.rsplit("/", 1)[-1].removesuffix(".eml")


def _stored_images(s3, bucket: str, raw_key: str) -> dict[str, WebImage]:
    keys = set(lake.list_keys(s3, bucket, lake.files_prefix(raw_key)))
    stored = {}
    for key in keys:
        if key.endswith(".meta.json") or lake.sidecar_key(key) not in keys:
            continue
        meta = lake.read_json(s3, bucket, lake.sidecar_key(key)) or {}
        if meta.get("sourceUrl"):
            stored[meta["sourceUrl"]] = WebImage(meta["contentType"], lake.read_raw(s3, bucket, key))
    return stored


def build_email_pdf_defs(source: MailboxGXSource) -> list:
    src = source.source
    raw_prefix, pdf_prefix = f"raw/{src}/", paths.pdf_prefix(src, source.pdf_iso3, PDF_FORMAT_SLUG)

    def pdf_key(raw_key: str) -> str:
        sha = _email_sha(raw_key)
        return paths.pdf_key(src, source.pdf_iso3, PDF_FORMAT_SLUG, sha, f"{sha}.pdf")

    def emails_without_pdf(s3, bucket: str) -> list[str]:
        with_pdf = set(lake.list_keys(s3, bucket, pdf_prefix))
        quarantined = set(lake.list_keys(s3, bucket, lake.quarantine_prefix(src)))
        return [
            key for key in lake.list_keys(s3, bucket, raw_prefix)
            if key.endswith(".eml") and not lake.is_file_key(key) and pdf_key(key) not in with_pdf
            and lake.quarantine_key(key) not in quarantined
        ]

    def download(context, s3, bucket: str, raw_key: str, urls: list[str], images: Images) -> None:
        for url in urls:
            try:
                image = download_image(url, source.pdf_image_hosts)
            except ImageMissing as e:
                context.log.warning("[%s pdf] image of %s left out of the PDF (%s): %s", src, raw_key, e, url)
                images.missing += 1
                continue
            except HostDown as e:
                context.log.warning("[%s pdf] image of %s not downloaded, PDF tried again later (%s): %s", src, raw_key, e, url)
                images.host_down = True
                continue
            lake.write_file(
                s3, bucket, raw_key, image.content, sha256=hashlib.sha256(image.content).hexdigest(), filename=None,
                content_type=image.content_type, meta={"emailSha256": _email_sha(raw_key), "sourceUrl": url},
            )
            images.found[url] = image

    def render(raw: bytes, images: Images):
        return render_pdf(raw, images.found, source.pdf_style, source.pdf_image_hosts)

    @dg.asset(
        name=f"{src}_pdf",
        group_name=f"{src}_gx",
        deps=[f"{src}_bronze"],
        description=(
            f"Render as a PDF, under S3 {pdf_prefix}, each {src} email in bronze that has no PDF yet and is not in quarantine. "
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
            images = Images(found=_stored_images(s3, bucket, raw_key))
            try:
                result = render(raw, images)
                if result.missing_images:
                    download(context, s3, bucket, raw_key, result.missing_images, images)
                    images_missing += images.missing
                    if images.host_down:
                        waiting += 1
                        continue
                    result = render(raw, images)
            except RenderFailed as e:
                context.log.error("[%s pdf] no PDF for %s: %s", src, raw_key, e)
                failed += 1
                continue
            lake.write_raw(s3, bucket, pdf_key(raw_key), result.pdf, "application/pdf")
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
