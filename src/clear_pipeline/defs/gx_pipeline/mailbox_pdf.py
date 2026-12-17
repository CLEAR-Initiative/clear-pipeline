import subprocess
import sys
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from html import escape
from typing import cast
from urllib.parse import unquote

from clear_pipeline.defs.gx_pipeline.mailbox_files import content_id, message_leaves, part_content, part_html

__all__ = ["RenderFailed", "message_pdf", "render_pdf"]

RENDER_TIMEOUT_SECONDS = 60
_PDF_PAGE = "@page { size: A4; margin: 1cm }"


class RenderFailed(Exception):
    ...


def message_pdf(raw: bytes) -> bytes:
    from weasyprint import CSS, HTML
    from weasyprint.urls import URLFetcher, URLFetcherResponse

    message = BytesParser(policy=policy.default).parsebytes(raw)
    body = cast("EmailMessage | None", message.get_body(preferencelist=("html", "plain")))
    if body is None:
        raise ValueError("no text/html or text/plain part")
    html = part_html(body)
    if body.get_content_type() == "text/plain":
        html = f'<pre style="white-space: pre-wrap">{escape(html)}</pre>'
    parts = {content_id(part): part for part in message_leaves(message)}

    class EmbeddedOnlyFetcher(URLFetcher):
        def fetch(self, url, headers=None):
            if url.lower().startswith("cid:"):
                part = parts[unquote(url[4:])]
                return URLFetcherResponse(url, part_content(part), {"Content-Type": part.get_content_type()})
            return super().fetch(url, headers)

    fetcher = EmbeddedOnlyFetcher(allowed_protocols=("data",))
    return HTML(string=html, url_fetcher=fetcher, media_type="screen").write_pdf(
        stylesheets=[CSS(string=_PDF_PAGE)], presentational_hints=True,
    )


def render_pdf(raw: bytes) -> bytes:
    try:
        child = subprocess.run(
            [sys.executable, "-m", __name__], input=raw, capture_output=True, timeout=RENDER_TIMEOUT_SECONDS, env={},
        )
    except subprocess.TimeoutExpired as e:
        raise RenderFailed(f"stopped after {e.timeout} seconds") from e
    if child.returncode != 0:
        (*_, last_line) = child.stderr.decode("utf-8", "replace").strip().splitlines() or [""]
        raise RenderFailed(f"exit status {child.returncode}: {last_line}")
    return child.stdout


if __name__ == "__main__":
    sys.stdout.buffer.write(message_pdf(sys.stdin.buffer.read()))
