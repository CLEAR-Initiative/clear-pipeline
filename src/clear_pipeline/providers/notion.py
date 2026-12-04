"""Notion API — read a database's rows.

Used by the analysis-taxonomy sync (clear #1855): the taxonomy is edited in two
Notion databases and synced into the ``taxonomy.json`` artifact. Read-only; this
module has no write path, because nothing in the pipeline may edit the source of
truth.

Endpoint: ``POST https://api.notion.com/v1/databases/<id>/query``
Auth:     ``Authorization: Bearer`` (env ``NOTION_TOKEN``) — an internal
          integration token with the databases shared to it.
Docs:     https://developers.notion.com/reference/post-database-query

API version is pinned to ``2022-06-28``. Under the newer ``2025-09-03`` version
a database fans out into *data sources* and this endpoint is replaced by
``/data_sources/<id>/query``; both taxonomy databases have exactly one data
source, so the pinned version reads them correctly and keeps one code path. A
database ID is not a credential (clear-infrastructure/docs/credentials.md counts
it as a public identifier), so callers pass IDs in plain config.
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any

import httpx

logger = logging.getLogger(__name__)

_API = "https://api.notion.com/v1"
_VERSION = "2022-06-28"
_PAGE_SIZE = 100  # endpoint maximum
_DEFAULT_TIMEOUT = float(os.environ.get("NOTION_TIMEOUT_SECONDS", "30"))

# Notion allows ~3 requests/second averaged. A 429 carries Retry-After; 5xx gets
# the same backoff so one blip doesn't fail a sync that is otherwise a few calls.
_MAX_ATTEMPTS = 4
_BACKOFF_BASE_SECONDS = 1.0

# Guards against an unbounded loop if the API ever returns a cursor that doesn't
# advance. 695 taxonomy rows are 7 pages, so this is ~14x headroom.
_MAX_PAGES = 100


class NotionError(RuntimeError):
    """A Notion request failed, or the token is missing."""


def _token(explicit: str | None) -> str:
    token = explicit or os.environ.get("NOTION_TOKEN")
    if not token:
        raise NotionError(
            "NOTION_TOKEN is not set — an internal integration token from "
            "notion.so/my-integrations, with the database shared to it"
        )
    return token


def _post(client: httpx.Client, path: str, payload: dict) -> dict:
    """POST with retry on 429/5xx. Any other error raises immediately."""
    for attempt in range(1, _MAX_ATTEMPTS + 1):
        response = client.post(path, json=payload)
        if response.status_code < 400:
            return response.json()
        retryable = response.status_code == 429 or response.status_code >= 500
        if not retryable or attempt == _MAX_ATTEMPTS:
            # Notion's body names the cause (unauthorized, object_not_found —
            # which is also what an unshared database returns). Surface it:
            # "not found" and "not shared with the integration" read alike
            # otherwise, and the fix is different.
            raise NotionError(
                f"Notion {path} failed with HTTP {response.status_code}: "
                f"{response.text[:300]}"
            )
        wait = float(response.headers.get("Retry-After") or
                     _BACKOFF_BASE_SECONDS * 2 ** (attempt - 1))
        logger.warning(
            "[notion] %s returned %d, retry %d/%d in %.1fs",
            path, response.status_code, attempt, _MAX_ATTEMPTS, wait,
        )
        time.sleep(wait)
    raise NotionError("unreachable: the retry loop exits by return or raise")


def query_database(
    database_id: str,
    *,
    token: str | None = None,
    timeout: float = _DEFAULT_TIMEOUT,
) -> list[dict]:
    """Every row of ``database_id``, following pagination.

    Returns the raw page objects — use :func:`plain_text` to read a property and
    :func:`page_id` for a row's stable identity.
    """
    headers = {
        "Authorization": f"Bearer {_token(token)}",
        "Notion-Version": _VERSION,
        "Content-Type": "application/json",
    }
    rows: list[dict] = []
    cursor: str | None = None
    with httpx.Client(base_url=_API, headers=headers, timeout=timeout) as client:
        for _ in range(_MAX_PAGES):
            payload: dict[str, Any] = {"page_size": _PAGE_SIZE}
            if cursor:
                payload["start_cursor"] = cursor
            page = _post(client, f"/databases/{database_id}/query", payload)
            rows.extend(page.get("results") or [])
            if not page.get("has_more"):
                logger.info("[notion] %s: %d rows", database_id, len(rows))
                return rows
            cursor = page.get("next_cursor")
            if not cursor:
                # has_more with no cursor: nothing left to ask for, and looping
                # would re-read page one forever.
                raise NotionError(
                    f"Notion {database_id} reported more rows but gave no cursor "
                    f"after {len(rows)} rows"
                )
    raise NotionError(
        f"Notion {database_id} did not finish paginating within {_MAX_PAGES} pages"
    )


def page_id(row: dict) -> str:
    """A row's Notion page id — stable across renames and edits.

    This is the taxonomy sync's identity anchor: a node's key is derived from
    its labels, so only the page id survives someone renaming it.
    """
    value = row.get("id")
    if not value:
        raise NotionError(f"Notion row has no id: {str(row)[:200]}")
    return str(value).replace("-", "")


def plain_text(prop: dict | None) -> str:
    """One property value as text, or ``""`` when it is empty or absent.

    ``title`` and ``rich_text`` are arrays of runs: Notion splits a long value
    across runs (each capped at 2000 characters), so they are joined rather than
    read from element zero. A 14,899-character taxonomy definition arrives this
    way.
    """
    if not prop:
        return ""
    kind = prop.get("type")
    if kind in ("title", "rich_text"):
        return "".join(run.get("plain_text") or "" for run in prop.get(kind) or [])
    if kind == "select":
        return ((prop.get("select") or {}).get("name") or "")
    if kind == "multi_select":
        return ", ".join(o.get("name") or "" for o in prop.get("multi_select") or [])
    if kind == "status":
        return ((prop.get("status") or {}).get("name") or "")
    if kind == "number":
        value = prop.get("number")
        return "" if value is None else str(value)
    if kind in ("url", "email", "phone_number"):
        return prop.get(kind) or ""
    if kind == "checkbox":
        return "true" if prop.get("checkbox") else "false"
    if kind == "formula":
        formula = prop.get("formula") or {}
        value = formula.get(formula.get("type") or "")
        return "" if value is None else str(value)
    return ""


def field(row: dict, name: str) -> str:
    """Read one named property of ``row`` as text."""
    return plain_text((row.get("properties") or {}).get(name))


def number(row: dict, name: str) -> float | None:
    """Read one named number property, or None when unset."""
    prop = (row.get("properties") or {}).get(name) or {}
    return prop.get("number") if prop.get("type") == "number" else None
