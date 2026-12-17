import hashlib
import io
from collections.abc import Iterator
from dataclasses import dataclass, field
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from html.parser import HTMLParser
from typing import cast
from urllib.parse import unquote

from PIL import Image

__all__ = ["MessageFile", "message_files", "content_id", "message_leaves", "part_content", "part_html"]

_MAX_DECORATION_PX = 300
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


def message_leaves(part: EmailMessage) -> Iterator[EmailMessage]:
    whole = part.get_content_disposition() == "attachment" or part.get_content_type() == "message/rfc822"
    if part.is_multipart() and not whole:
        for child in cast("list[EmailMessage]", part.get_payload()):
            yield from message_leaves(child)
    else:
        yield part


def part_content(part: EmailMessage) -> bytes:
    if part.is_multipart():
        whole = part
        if part.get_content_type() == "message/rfc822":
            (whole,) = cast("list[EmailMessage]", part.get_payload())
        return whole.as_bytes(policy=_VERBATIM)
    return cast("bytes", part.get_payload(decode=True))


def part_html(part: EmailMessage) -> str:
    try:
        return part.get_content()
    except LookupError:
        return part_content(part).decode("utf-8", "replace")


def content_id(part: EmailMessage) -> str | None:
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
    leaves = [(part, _is_attachment(part)) for part in message_leaves(message)]
    alt_texts = _CidAltTexts()
    for part, attached in leaves:
        if part.get_content_type() == "text/html" and not attached:
            alt_texts.feed(part_html(part))
    files: dict[str, MessageFile] = {}
    for part, attached in leaves:
        if not attached and part.get_content_maintype() != "image":
            continue
        content = part_content(part)
        inline_meta = {}
        if not attached:
            if _is_decoration(content):
                continue
            cid = content_id(part)
            inline_meta = {"contentId": cid, "altText": alt_texts.by_cid.get(cid or "")}
        sha256 = hashlib.sha256(content).hexdigest()
        files.setdefault(
            sha256, MessageFile(content, sha256, part.get_content_type(), part.get_filename(), inline_meta),
        )
    return list(files.values())
