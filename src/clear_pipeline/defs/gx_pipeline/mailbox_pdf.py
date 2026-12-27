import base64
import json
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from html import escape
from typing import cast
from urllib.parse import unquote, urlsplit

from clear_pipeline.defs.gx_pipeline.mailbox_files import content_id, message_leaves, part_content, part_html

__all__ = ["RenderFailed", "Rendered", "WebImage", "message_pdf", "render_pdf"]

RENDER_TIMEOUT_SECONDS = 60
_PDF_PAGE = "@page { size: A4; margin: 1cm }"


class RenderFailed(Exception):
    ...


@dataclass(frozen=True)
class WebImage:
    content_type: str
    content: bytes


@dataclass(frozen=True)
class Rendered:
    pdf: bytes
    missing_images: list[str]


def _html(message: EmailMessage) -> str:
    body = cast("EmailMessage | None", message.get_body(preferencelist=("html", "plain")))
    if body is None:
        raise ValueError("no text/html or text/plain part")
    html = part_html(body)
    if body.get_content_type() == "text/plain":
        return f'<pre style="white-space: pre-wrap">{escape(html)}</pre>'
    return html


def message_pdf(
    raw: bytes, images: Mapping[str, WebImage] | None = None, style: str = "",
    image_hosts: frozenset[str] = frozenset(),
) -> Rendered:
    from weasyprint import CSS, HTML
    from weasyprint.urls import URLFetcher, URLFetcherResponse

    message = BytesParser(policy=policy.default).parsebytes(raw)
    parts = {content_id(part): part for part in message_leaves(message)}
    downloaded = dict(images or {})
    missing: list[str] = []

    class EmbeddedOnlyFetcher(URLFetcher):
        def fetch(self, url, headers=None):
            if url.lower().startswith("cid:"):
                part = parts[unquote(url[4:])]
                return URLFetcherResponse(url, part_content(part), {"Content-Type": part.get_content_type()})
            if url in downloaded:
                image = downloaded[url]
                return URLFetcherResponse(url, image.content, {"Content-Type": image.content_type})
            if urlsplit(url).scheme == "https" and urlsplit(url).hostname in image_hosts and url not in missing:
                missing.append(url)
            return super().fetch(url, headers)

    fetcher = EmbeddedOnlyFetcher(allowed_protocols=("data",))
    pdf = HTML(string=_html(message), url_fetcher=fetcher, media_type="screen").write_pdf(
        stylesheets=[CSS(string=_PDF_PAGE), CSS(string=style)], presentational_hints=True,
    )
    return Rendered(pdf, missing)


def render_pdf(
    raw: bytes, images: Mapping[str, WebImage] | None = None, style: str = "",
    image_hosts: frozenset[str] = frozenset(),
) -> Rendered:
    request = json.dumps({
        "raw": base64.b64encode(raw).decode(),
        "images": {url: [image.content_type, base64.b64encode(image.content).decode()] for url, image in (images or {}).items()},
        "style": style,
        "image_hosts": sorted(image_hosts),
    }).encode()
    try:
        child = subprocess.run(
            [sys.executable, "-m", __name__], input=request, capture_output=True, timeout=RENDER_TIMEOUT_SECONDS, env={},
        )
    except subprocess.TimeoutExpired as e:
        raise RenderFailed(f"stopped after {e.timeout} seconds") from e
    if child.returncode != 0:
        (*_, last_line) = child.stderr.decode("utf-8", "replace").strip().splitlines() or [""]
        raise RenderFailed(f"exit status {child.returncode}: {last_line}")
    reply = json.loads(child.stdout)
    return Rendered(base64.b64decode(reply["pdf"]), reply["missing_images"])


if __name__ == "__main__":
    received = json.loads(sys.stdin.buffer.read())
    rendered = message_pdf(
        base64.b64decode(received["raw"]),
        {url: WebImage(content_type, base64.b64decode(content)) for url, (content_type, content) in received["images"].items()},
        received["style"],
        frozenset(received["image_hosts"]),
    )
    sys.stdout.write(json.dumps({"pdf": base64.b64encode(rendered.pdf).decode(), "missing_images": rendered.missing_images}))
