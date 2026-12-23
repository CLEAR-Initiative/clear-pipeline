import base64
import json
import subprocess
import sys
from collections.abc import Mapping
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from html import escape
from html.parser import HTMLParser
from typing import cast
from urllib.parse import unquote, urlsplit

from clear_pipeline.defs.gx_pipeline.mailbox_files import content_id, message_leaves, part_content, part_html

__all__ = ["RenderFailed", "message_pdf", "render_pdf", "web_image_urls"]

RENDER_TIMEOUT_SECONDS = 60
_VOID_TAGS = frozenset({"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"})
_PDF_PAGE = "@page { size: A4; margin: 1cm }"
_MAILCHIMP_IMAGE_BLOCKS = (
    ".mcnImageBlock, .mcnImageBlock > tbody, .mcnImageBlock > tbody > tr, .mcnImageBlockInner { display: block }"
)
_FORWARDED = "#mail-editor-reference-message-body"
_ONLY_THE_FORWARDED_EMAIL = (
    f"body:has({_FORWARDED}) *:not(:has({_FORWARDED})):not({_FORWARDED}):not({_FORWARDED} *) {{ display: none }}"
)


class RenderFailed(Exception):
    ...


class _ImageSources(HTMLParser):
    def __init__(self, left_out: frozenset[str]):
        super().__init__()
        self.left_out = left_out
        self.urls: list[str] = []
        self._open: list[str] = []
        self._left_out_at: int | None = None

    def handle_starttag(self, tag, attrs):
        values = dict(attrs)
        if tag == "img" and values.get("src") and self._left_out_at is None:
            self.urls.append(values["src"])
        if tag in _VOID_TAGS:
            return
        marks = {f"#{values['id']}"} if values.get("id") else set()
        marks |= {f".{name}" for name in (values.get("class") or "").split()}
        if self._left_out_at is None and marks & self.left_out:
            self._left_out_at = len(self._open)
        self._open.append(tag)

    def handle_endtag(self, tag):
        if tag in self._open:
            while self._open.pop() != tag:
                pass
        if self._left_out_at is not None and len(self._open) <= self._left_out_at:
            self._left_out_at = None


def _left_out_css(left_out: frozenset[str]) -> str:
    return f"{', '.join(sorted(left_out))} {{ display: none }}" if left_out else ""


def _html(message: EmailMessage) -> tuple[str, EmailMessage]:
    body = cast("EmailMessage | None", message.get_body(preferencelist=("html", "plain")))
    if body is None:
        raise ValueError("no text/html or text/plain part")
    html = part_html(body)
    if body.get_content_type() == "text/plain":
        html = f'<pre style="white-space: pre-wrap">{escape(html)}</pre>'
    return html, body


def web_image_urls(raw: bytes, hosts: frozenset[str], left_out: frozenset[str] = frozenset()) -> list[str]:
    if not hosts:
        return []
    html, body = _html(BytesParser(policy=policy.default).parsebytes(raw))
    if body.get_content_type() != "text/html":
        return []
    sources = _ImageSources(left_out)
    sources.feed(html)
    return [
        url for url in dict.fromkeys(sources.urls)
        if urlsplit(url).scheme == "https" and urlsplit(url).hostname in hosts
    ]


def message_pdf(
    raw: bytes, images: Mapping[str, tuple[str, bytes]] | None = None, left_out: frozenset[str] = frozenset(),
) -> bytes:
    from weasyprint import CSS, HTML
    from weasyprint.urls import URLFetcher, URLFetcherResponse

    message = BytesParser(policy=policy.default).parsebytes(raw)
    html, _ = _html(message)
    parts = {content_id(part): part for part in message_leaves(message)}
    downloaded = dict(images or {})

    class EmbeddedOnlyFetcher(URLFetcher):
        def fetch(self, url, headers=None):
            if url.lower().startswith("cid:"):
                part = parts[unquote(url[4:])]
                return URLFetcherResponse(url, part_content(part), {"Content-Type": part.get_content_type()})
            if url in downloaded:
                image_type, content = downloaded[url]
                return URLFetcherResponse(url, content, {"Content-Type": image_type})
            return super().fetch(url, headers)

    fetcher = EmbeddedOnlyFetcher(allowed_protocols=("data",))
    return HTML(string=html, url_fetcher=fetcher, media_type="screen").write_pdf(
        stylesheets=[
            CSS(string=_PDF_PAGE), CSS(string=_MAILCHIMP_IMAGE_BLOCKS), CSS(string=_ONLY_THE_FORWARDED_EMAIL),
            CSS(string=_left_out_css(left_out)),
        ],
        presentational_hints=True,
    )


def render_pdf(
    raw: bytes, images: Mapping[str, tuple[str, bytes]] | None = None, left_out: frozenset[str] = frozenset(),
) -> bytes:
    request = json.dumps({
        "raw": base64.b64encode(raw).decode(),
        "images": {url: [image_type, base64.b64encode(content).decode()] for url, (image_type, content) in (images or {}).items()},
        "left_out": sorted(left_out),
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
    return child.stdout


if __name__ == "__main__":
    received = json.loads(sys.stdin.buffer.read())
    sys.stdout.buffer.write(message_pdf(
        base64.b64decode(received["raw"]),
        {url: (image_type, base64.b64decode(content)) for url, (image_type, content) in received["images"].items()},
        frozenset(received["left_out"]),
    ))
