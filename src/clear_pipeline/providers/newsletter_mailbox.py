import imaplib
import io
import re
import ssl
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC
from email import policy
from email.message import EmailMessage
from email.parser import BytesHeaderParser, BytesParser
from email.utils import getaddresses, parsedate_to_datetime
from html.parser import HTMLParser
from typing import cast
from urllib.parse import unquote

import redis
from PIL import Image

from clear_pipeline.signals.config import settings

__all__ = [
    "FolderBatch",
    "MessageFile",
    "authentication_results",
    "commit_cursor",
    "fetch_after",
    "get_cursor",
    "message_files",
    "received_at",
    "sender_rejection",
    "stage_cursor",
]

_redis = redis.from_url(settings.redis_url, decode_responses=True)

_FETCHED_UID = re.compile(rb"UID (\d+)")
_COMMENT = re.compile(r"\([^)]*\)")
MAX_DECORATION_PX = 300
_VERBATIM = policy.default.clone(refold_source="none")


@dataclass(frozen=True)
class FolderBatch:
    """Messages after the cursor, oldest first, and the folder's UIDVALIDITY
    (the cursor to store is ``(uidvalidity, max uid)``)."""

    uidvalidity: int
    messages: list[tuple[int, bytes]]


def _check(status: str, data: list, what: str) -> list:
    if status != "OK":
        raise RuntimeError(f"IMAP {what} failed: {status} {data!r}")
    return data


def _quote(folder: str) -> str:
    return '"' + folder.replace("\\", "\\\\").replace('"', '\\"') + '"'


def fetch_after(folder: str, uidvalidity: int | None, last_uid: int) -> FolderBatch:
    """Every message in ``folder`` with a UID above ``last_uid``. When the
    folder's UIDVALIDITY differs from ``uidvalidity`` (folder recreated or
    migrated, or no cursor yet) its old UIDs mean nothing: the whole folder is
    returned, and the caller dedups on its own ids.

    Raises when the mailbox credentials are empty, so an environment without
    them can't poll by accident, and on any IMAP failure."""
    host = settings.clear_mailbox_imap_host
    user = settings.clear_mailbox_imap_user
    password = settings.clear_mailbox_imap_password
    if not (host and user and password):
        raise RuntimeError("Newsletter mailbox credentials are not configured (CLEAR_MAILBOX_IMAP_*)")

    with imaplib.IMAP4_SSL(
        host, settings.clear_mailbox_imap_port, ssl_context=ssl.create_default_context()
    ) as imap:
        imap.login(user, password)
        _check(*imap.select(_quote(folder), readonly=True), what=f"EXAMINE {folder}")
        # The untagged `OK [UIDVALIDITY n]` EXAMINE answered with.
        _name, validity = imap.response("UIDVALIDITY")
        if not validity or validity[0] is None:
            raise RuntimeError(f"IMAP folder {folder} reported no UIDVALIDITY")
        current = int(validity[-1])
        after = last_uid if current == uidvalidity else 0

        (found,) = _check(*imap.uid("SEARCH", f"UID {after + 1}:*"), what="UID SEARCH")
        # `n:*` always matches the highest UID, even below n: filter again.
        uids = sorted(uid for uid in map(int, found.split()) if uid > after)

        messages: list[tuple[int, bytes]] = []
        for uid in uids:
            data = _check(*imap.uid("FETCH", str(uid), "(UID BODY.PEEK[])"), what=f"UID FETCH {uid}")
            parts = [p for p in data if isinstance(p, tuple)]
            if len(parts) != 1 or not (m := _FETCHED_UID.search(parts[0][0])) or int(m.group(1)) != uid:
                raise RuntimeError(f"IMAP UID FETCH {uid} returned an unexpected response")
            messages.append((uid, parts[0][1]))
    return FolderBatch(uidvalidity=current, messages=messages)


def get_cursor(source: str) -> tuple[int | None, int]:
    """``(uidvalidity, last uid)`` stored under ``<source>:last_synced`` as
    ``UIDVALIDITY:UID``; ``(None, 0)`` before the first clean batch."""
    value = cast("str | None", _redis.get(f"{source}:last_synced"))
    if not value:
        return None, 0
    validity, uid = value.split(":")
    return int(validity), int(uid)


def stage_cursor(source: str, cursor: tuple[int, int] | None) -> None:
    """Hold the cursor a fetched batch would advance to, without advancing it
    (``None`` clears it). Staged in Redis, not in memory: the step that commits
    it may run in another process than the one that fetched."""
    if cursor is None:
        _redis.delete(f"{source}:pending_cursor")
    else:
        _redis.set(f"{source}:pending_cursor", f"{cursor[0]}:{cursor[1]}")


def commit_cursor(source: str) -> None:
    """Advance the cursor to the staged one, once the batch went all the way
    through. Nothing staged → unchanged."""
    pending = cast("str | None", _redis.get(f"{source}:pending_cursor"))
    if pending:
        _redis.set(f"{source}:last_synced", pending)
        _redis.delete(f"{source}:pending_cursor")


# ──────────────────────────────────────────────────────────────────────────────
# Sender trust
# ──────────────────────────────────────────────────────────────────────────────
def _aligned(from_domain: str, domain: str) -> bool:
    domain = domain.lower().rstrip(".")
    return from_domain == domain or from_domain.endswith(f".{domain}")


def _auth_passes(auth_results: str, from_domain: str) -> bool:
    """DMARC pass for the From domain, or a DKIM pass signed by the From domain
    (or a parent). A bare DKIM pass is not enough: anyone can DKIM-sign their
    own domain and put ours in From."""
    _authserv_id, *results = _COMMENT.sub("", auth_results).split(";")
    for result in results:
        method = re.match(r"\s*([\w-]+)\s*=\s*([\w-]+)", result)
        if not method or method.group(2).lower() != "pass":
            continue
        props = {k.lower(): v for k, v in re.findall(r"([\w-]+\.[\w-]+)\s*=\s*([^\s;]+)", result)}
        kind = method.group(1).lower()
        if kind == "dmarc" and _aligned(from_domain, props.get("header.from", from_domain)):
            return True
        if kind == "dkim" and "header.d" in props and _aligned(from_domain, props["header.d"]):
            return True
    return False


def authentication_results(raw: bytes) -> str | None:
    """The topmost ``Authentication-Results`` header: the receiving server
    prepends its own, so any copy below it came with the message and may be
    forged."""
    results = BytesHeaderParser(policy=policy.default).parsebytes(raw).get_all("Authentication-Results", [])
    return " ".join(str(results[0]).split()) if results else None


def received_at(raw: bytes) -> str:
    received = str(BytesHeaderParser(policy=policy.default).parsebytes(raw).get("Received", ""))
    try:
        at = parsedate_to_datetime(received.rsplit(";", 1)[-1])
    except ValueError:
        return ""
    return at.astimezone(UTC).isoformat() if at.tzinfo else ""


def sender_rejection(raw: bytes, allowed_senders: set[str], *, require_auth: bool) -> str | None:
    """Why this message can't be trusted, or None when it can: exactly one From
    address, on ``allowed_senders`` (lowercased), and — unless ``require_auth``
    is off — a passing DKIM/DMARC result in ``authentication_results``."""
    headers = BytesHeaderParser(policy=policy.default).parsebytes(raw)
    addresses = [addr.lower() for _name, addr in getaddresses([str(h) for h in headers.get_all("From", [])])]
    if len(addresses) != 1 or "@" not in addresses[0]:
        return f"expected exactly one From address, got {addresses!r}"
    sender = addresses[0]
    if sender not in allowed_senders:
        return f"sender {sender} is not allowlisted"
    if not require_auth:
        return None
    auth_results = authentication_results(raw)
    if auth_results is None:
        return "no Authentication-Results header"
    if not _auth_passes(auth_results, sender.rsplit("@", 1)[1]):
        return "no aligned DKIM or DMARC pass in Authentication-Results"
    return None


@dataclass(frozen=True)
class MessageFile:
    content: bytes
    content_type: str
    filename: str | None
    inline: bool = False
    content_id: str | None = None
    alt_text: str | None = None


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
    if part.is_multipart() and part.get_content_disposition() != "attachment":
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


def _is_decoration(image: bytes) -> bool:
    try:
        with Image.open(io.BytesIO(image)) as opened:
            return max(opened.size) <= MAX_DECORATION_PX
    except (OSError, ValueError, Image.DecompressionBombError):
        return False


def message_files(raw: bytes) -> list[MessageFile]:
    leaves = list(_leaves(BytesParser(policy=policy.default).parsebytes(raw)))
    alt_texts = _CidAltTexts()
    for part in leaves:
        if part.get_content_type() == "text/html" and part.get_content_disposition() != "attachment":
            alt_texts.feed(_html(part))
    files = []
    for part in leaves:
        content_type, filename = part.get_content_type(), part.get_filename()
        if part.get_content_disposition() == "attachment":
            files.append(MessageFile(_content(part), content_type, filename))
        elif part.get_content_maintype() == "image" and not _is_decoration(content := _content(part)):
            cid = str(part.get("Content-ID", "")).strip().strip("<>") or None
            files.append(MessageFile(content, content_type, filename, True, cid, alt_texts.by_cid.get(cid or "")))
    return files
