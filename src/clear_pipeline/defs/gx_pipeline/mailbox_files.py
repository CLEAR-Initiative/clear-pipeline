import hashlib
import io
import sys
from collections.abc import Iterator
from dataclasses import dataclass, field
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from html import escape
from html.parser import HTMLParser
from typing import cast
from urllib.parse import unquote

from PIL import Image

__all__ = ["MessageFile", "message_files", "message_pdf"]

_MAX_DECORATION_PX = 300
_PDF_PAGE = "@page { size: A4; margin: 1cm }"
_VERBATIM = policy.default.clone(refold_source="none")


@dataclass(frozen=True)
class MessageFile:
    content: bytes
    sha256: str
    content_type: str
    filename: str | None
    inline_meta: dict[str, str | None] = field(default_factory=dict)


class _CidAltTexts(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.by_cid: dict[str, str | None] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        src = values.get("src") or ""
        if tag == "img" and src.lower().startswith("cid:"):
            self.by_cid[unquote(src[4:])] = values.get("alt")


def _leaves(part: EmailMessage) -> Iterator[EmailMessage]:
    whole = part.get_content_disposition() == "attachment" or part.get_content_type() == "message/rfc822"
    if part.is_multipart() and not whole:
        for child in cast("list[EmailMessage]", part.get_payload()):
            yield from _leaves(child)
    else:
        yield part


def _content(part: EmailMessage) -> bytes:
    if part.is_multipart():
        whole = part
        if part.get_content_type() == "message/rfc822":
            (whole,) = cast("list[EmailMessage]", part.get_payload())
        return whole.as_bytes(policy=_VERBATIM)
    return cast("bytes", part.get_payload(decode=True))


def _html(part: EmailMessage) -> str:
    try:
        return part.get_content()
    except LookupError:
        return _content(part).decode("utf-8", "replace")


def _content_id(part: EmailMessage) -> str | None:
    return str(part.get("Content-ID", "")).strip().strip("<>") or None


def _is_attachment(part: EmailMessage) -> bool:
    disposition = part.get_content_disposition()
    if disposition == "attachment" or part.get_content_type() == "message/rfc822":
        return True
    if part.get_filename() is None or part.get_content_maintype() == "image":
        return False
    return disposition is None or (disposition == "inline" and part.get_content_maintype() != "text")


def _is_decoration(image: bytes) -> bool:
    try:
        with Image.open(io.BytesIO(image)) as opened:
            return max(opened.size) <= _MAX_DECORATION_PX
    except (OSError, ValueError, Image.DecompressionBombError):
        return False


def message_files(raw: bytes) -> list[MessageFile]:
    message = BytesParser(policy=policy.default).parsebytes(raw)
    leaves = [(part, _is_attachment(part)) for part in _leaves(message)]
    alt_texts = _CidAltTexts()
    for part, attached in leaves:
        if part.get_content_type() == "text/html" and not attached:
            alt_texts.feed(_html(part))
    files: dict[str, MessageFile] = {}
    for part, attached in leaves:
        if not attached and part.get_content_maintype() != "image":
            continue
        content = _content(part)
        inline_meta = {}
        if not attached:
            if _is_decoration(content):
                continue
            cid = _content_id(part)
            inline_meta = {"contentId": cid, "altText": alt_texts.by_cid.get(cid or "")}
        sha256 = hashlib.sha256(content).hexdigest()
        files.setdefault(
            sha256, MessageFile(content, sha256, part.get_content_type(), part.get_filename(), inline_meta),
        )
    return list(files.values())


def message_pdf(raw: bytes) -> bytes:
    from weasyprint import CSS, HTML
    from weasyprint.urls import URLFetcher, URLFetcherResponse

    message = BytesParser(policy=policy.default).parsebytes(raw)
    body = cast("EmailMessage | None", message.get_body(preferencelist=("html", "plain")))
    if body is None:
        raise ValueError("no text/html or text/plain part")
    html = _html(body)
    if body.get_content_type() == "text/plain":
        html = f'<pre style="white-space: pre-wrap">{escape(html)}</pre>'
    parts = {_content_id(part): part for part in _leaves(message)}

    class EmbeddedOnlyFetcher(URLFetcher):
        def fetch(self, url, headers=None):
            if url.lower().startswith("cid:"):
                part = parts[unquote(url[4:])]
                return URLFetcherResponse(url, _content(part), {"Content-Type": part.get_content_type()})
            return super().fetch(url, headers)

    fetcher = EmbeddedOnlyFetcher(allowed_protocols=("data",))
    return HTML(string=html, url_fetcher=fetcher, media_type="screen").write_pdf(
        stylesheets=[CSS(string=_PDF_PAGE)], presentational_hints=True,
    )


if __name__ == "__main__":
    sys.stdout.buffer.write(message_pdf(sys.stdin.buffer.read()))
