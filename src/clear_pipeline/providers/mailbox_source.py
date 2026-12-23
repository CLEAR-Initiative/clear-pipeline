import html
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email import policy
from email.parser import BytesParser
from email.utils import getaddresses, parsedate_to_datetime
from html.parser import HTMLParser
from typing import Protocol

from pydantic import BaseModel

from clear_pipeline.providers.llm import make_llm_provider

__all__ = [
    "Email",
    "EmailError",
    "EmailText",
    "parse",
    "read_answer",
    "sent_at",
    "squash",
]


class EmailError(ValueError):
    ...


@dataclass(frozen=True)
class Email:
    message_id: str | None
    subject: str
    sent_at: datetime
    text: str


class _HtmlText(HTMLParser):
    _BLOCKS = {"div", "td", "tr", "table", "tbody", "ul", "ol", "br", "h1", "h2", "h3", "h4"}
    _HIDDEN = {"style", "script"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.out: list[str] = []
        self._hidden = 0

    def handle_starttag(self, tag, attrs):
        if tag in self._HIDDEN:
            self._hidden += 1
        elif tag == "li":
            self.out.append("\n* ")
        elif tag == "p" or tag in self._BLOCKS:
            self.out.append("\n")

    def handle_endtag(self, tag):
        if tag in self._HIDDEN:
            self._hidden = max(0, self._hidden - 1)
        elif tag == "p":
            self.out.append("\n\n")
        elif tag in self._BLOCKS or tag == "li":
            self.out.append("\n")

    def handle_data(self, data):
        if not self._hidden:
            self.out.append(data)


def _body_text(msg) -> str:
    part = msg.get_body(preferencelist=("html", "plain"))
    if part is None:
        raise EmailError("no text/html or text/plain part")
    try:
        text = part.get_content()
    except LookupError as e:
        raise EmailError(f"undecodable body: {e}") from e
    if part.get_content_type() == "text/html":
        parser = _HtmlText()
        parser.feed(text)
        text = "".join(parser.out)
    else:
        text = html.unescape(text)
    text = text.replace("\r\n", "\n").replace("\xa0", " ")
    lines = "\n".join(" ".join(line.split()) for line in text.split("\n"))
    body = re.sub(r"\n{3,}", "\n\n", lines).strip()
    if not body:
        raise EmailError("empty body")
    return body


def sent_at(raw: bytes) -> datetime:
    return _sent_at(BytesParser(policy=policy.default).parsebytes(raw, headersonly=True))


def _sent_at(msg) -> datetime:
    raw = msg.get("Date")
    if raw is None:
        raise EmailError("no Date header")
    try:
        sent = parsedate_to_datetime(str(raw))
    except (TypeError, ValueError) as e:
        raise EmailError(f"malformed Date header {str(raw)!r}") from e
    if sent.tzinfo is None:
        raise EmailError(f"Date header {str(raw)!r} has no timezone")
    return sent.astimezone(UTC)


def parse(raw: bytes) -> Email:
    msg = BytesParser(policy=policy.default).parsebytes(raw)
    addresses = [addr.lower() for _name, addr in getaddresses([str(h) for h in msg.get_all("From", [])])]
    if len(addresses) != 1:
        raise EmailError(f"expected exactly one From address, got {addresses!r}")

    message_id = msg.get("Message-ID")
    return Email(
        message_id=str(message_id).strip() if message_id else None,
        subject=str(msg.get("Subject", "")).strip(),
        sent_at=_sent_at(msg),
        text=_body_text(msg),
    )


def squash(text: str) -> str:
    return " ".join(text.split())


class EmailText(Protocol):
    @property
    def subject(self) -> str: ...

    @property
    def text(self) -> str: ...


def read_answer[E: EmailText, A: BaseModel](
    email: E,
    *,
    system: str,
    schema: type[A],
    max_tokens: int,
    cache_key: str,
    check: Callable[[E, A], None],
) -> A:
    answer = make_llm_provider("extraction").complete_structured(
        system=system,
        user=f"<email>\nSubject: {email.subject}\n\n{email.text}\n</email>",
        schema=schema,
        max_tokens=max_tokens,
        cache_key=cache_key,
    )
    check(email, answer)
    return answer
