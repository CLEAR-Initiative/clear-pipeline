"""Build ``taxonomy.json`` from the two Notion databases, and classify the diff.

Notion is the source of truth for the analysis taxonomy (clear #1855): upper
management edits it there, and this module turns those rows into the artifact
the analysis module loads. Pure apart from the Notion read it is handed — the
caller fetches rows, so this stays unit-testable without network or S3.

**Identity.** A node's key is derived from its labels
(:func:`clear_pipeline.defs.analysis.taxonomy.node_key`), and those keys are
persisted outside the artifact — clear-api's ``taxonomyNodeKeys``, the per-node
deep-dive rows, and ``data.taxonomy.<task>.<node_key>``. So a rename in Notion
silently re-keys a node and orphans its stored analysis. Notion page IDs are
permanent and survive renames, so :func:`classify` uses an identity sidecar
(page id → last-known key) to report a rename as ``old_key -> new_key`` instead
of as one node added and one removed. The sidecar is the sync's own bookkeeping;
the pipeline never reads it, and ``taxonomy.json``'s schema is unchanged.

**Whitespace.** The artifact was generated from a workbook that used double
spaces after sentence periods; Notion collapsed them on import. 40 L2
definitions therefore differ from the artifact by 1-37 characters with no change
in meaning. :func:`classify` reports those separately so they cannot be mistaken
for edits, and so a real edit is never lost in that noise.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from clear_pipeline.defs.analysis.taxonomy import node_key
from clear_pipeline.providers import notion

# Not credentials — a Notion database ID is a public identifier
# (clear-infrastructure/docs/credentials.md).
L1_L2_DATABASE = "4295043895cf81ecbabce2d24c0f94ab"
L3_DATABASE = "4295043895cf814db34bdabb6fd0320e"

HIERARCHY = "Task > Level1 > Level2 > Level3"

_LEVEL_FROM_SELECT = {"Level 1": 1, "Level 2": 2}


class TaxonomySyncError(RuntimeError):
    """The Notion rows cannot be turned into a valid taxonomy."""


@dataclass(frozen=True)
class SourceNode:
    """One taxonomy node as it stands in Notion, with its page identity."""

    page_id: str
    task: str
    level: int
    name: str
    l1: str
    l2: str | None
    l3: str | None
    definition: str
    question: str
    order: float | None = None

    @property
    def path(self) -> tuple[str, ...]:
        return tuple(x for x in (self.task, self.l1, self.l2, self.l3) if x)

    @property
    def key(self) -> str:
        return node_key(self.path)

    def record(self) -> dict[str, Any]:
        """This node in ``taxonomy.json``'s node shape — no page id, no order.

        The artifact's schema must not change: the same eight fields, in the
        order the existing file uses.
        """
        return {
            "task": self.task,
            "level": self.level,
            "name": self.name,
            "l1": self.l1,
            "l2": self.l2,
            "l3": self.l3,
            "definition": self.definition,
            "question": self.question,
        }


def _row(page: dict, *names: str) -> str:
    for name in names:
        value = notion.field(page, name)
        if value:
            return value
    return ""


def nodes_from_l1_l2(rows: list[dict]) -> list[SourceNode]:
    """L1 and L2 nodes from the Level-1-and-2 database.

    ``Name`` is the node's own label and ``Level`` says which level it is. For
    an L1 row ``Name`` equals the ``Level 1`` select; for an L2 row ``Level 1``
    is its parent.
    """
    nodes: list[SourceNode] = []
    for page in rows:
        pid = notion.page_id(page)
        level_label = _row(page, "Level")
        level = _LEVEL_FROM_SELECT.get(level_label)
        if level is None:
            raise TaxonomySyncError(
                f"Notion row {pid} has Level={level_label!r}; expected one of "
                f"{sorted(_LEVEL_FROM_SELECT)}"
            )
        name = _row(page, "Name")
        l1 = _row(page, "Level 1")
        task = _row(page, "Task")
        if not name or not l1 or not task:
            raise TaxonomySyncError(
                f"Notion row {pid} is missing Task/Level 1/Name "
                f"(task={task!r} l1={l1!r} name={name!r})"
            )
        if level == 1 and name != l1:
            # The path for an L1 is Task → Name, so a disagreeing `Level 1`
            # select would make its key ambiguous.
            raise TaxonomySyncError(
                f"Notion L1 row {pid}: Name={name!r} but Level 1={l1!r}; they must match"
            )
        nodes.append(SourceNode(
            page_id=pid, task=task, level=level, name=name, l1=l1,
            l2=name if level == 2 else None, l3=None,
            definition=_row(page, "Definition"),
            question=_row(page, "Analytical question"),
            order=notion.number(page, "#"),
        ))
    return nodes


def nodes_from_l3(rows: list[dict]) -> list[SourceNode]:
    """L3 nodes from the Level-3 database.

    ``Level 2`` there is plain text, not a relation, so nothing in Notion
    guarantees it names a real L2. :func:`build_document` checks it.
    """
    nodes: list[SourceNode] = []
    for page in rows:
        pid = notion.page_id(page)
        name = _row(page, "Level 3")
        l1 = _row(page, "Level 1")
        l2 = _row(page, "Level 2")
        task = _row(page, "Task")
        if not name or not l1 or not l2 or not task:
            raise TaxonomySyncError(
                f"Notion L3 row {pid} is missing Task/Level 1/Level 2/Level 3 "
                f"(task={task!r} l1={l1!r} l2={l2!r} name={name!r})"
            )
        nodes.append(SourceNode(
            page_id=pid, task=task, level=3, name=name, l1=l1, l2=l2, l3=name,
            definition=_row(page, "Definition"),
            question=_row(page, "Analytical question"),
            order=notion.number(page, "#"),
        ))
    return nodes


def _check_parents(nodes: list[SourceNode]) -> None:
    """Every node below L1 must sit under a node that exists."""
    by_key = {n.key: n for n in nodes}
    orphans = []
    for node in nodes:
        if node.level == 1:
            continue
        parent = node_key(node.path[:-1])
        if parent not in by_key:
            orphans.append((node, parent))
    if orphans:
        detail = "; ".join(
            f"{n.page_id} ({' > '.join(n.path)}) has no parent {p!r}"
            for n, p in orphans[:5]
        )
        raise TaxonomySyncError(
            f"{len(orphans)} node(s) name a parent that does not exist: {detail}"
        )


def _check_unique(nodes: list[SourceNode]) -> None:
    seen: dict[str, SourceNode] = {}
    clashes = []
    for node in nodes:
        other = seen.get(node.key)
        if other is not None:
            clashes.append((node, other))
        else:
            seen[node.key] = node
    if clashes:
        detail = "; ".join(
            f"{a.key!r} from pages {a.page_id} and {b.page_id}" for a, b in clashes[:5]
        )
        raise TaxonomySyncError(f"{len(clashes)} duplicate node key(s): {detail}")


def _check_prose(nodes: list[SourceNode]) -> None:
    """Every node needs a definition and an analytical question.

    The question seeds the analyst prompt and its RAG query, so an empty one
    would silently degrade the analysis rather than fail.
    """
    for label, attr in (("a definition", "definition"), ("an analytical question", "question")):
        missing = [n.key for n in nodes if not (getattr(n, attr) or "").strip()]
        if missing:
            raise TaxonomySyncError(
                f"{len(missing)} node(s) are missing {label}: {missing[:5]}"
            )


def build_document(
    l1_l2_rows: list[dict],
    l3_rows: list[dict],
    *,
    source: dict[str, str],
) -> dict[str, Any]:
    """A complete ``taxonomy.json`` document from both databases' rows.

    Validates before returning: parents exist, keys are unique, and every node
    has a definition and a question. Raises :class:`TaxonomySyncError`
    otherwise, so a half-edited Notion state cannot become an artifact.
    """
    nodes = nodes_from_l1_l2(l1_l2_rows) + nodes_from_l3(l3_rows)
    if not nodes:
        raise TaxonomySyncError("Notion returned no taxonomy rows")
    _check_unique(nodes)
    _check_parents(nodes)
    _check_prose(nodes)

    # Ordered by level, then by Notion's own `#` within a level, so the file is
    # stable between runs and a diff shows real changes only.
    nodes.sort(key=lambda n: (n.level, n.order if n.order is not None else 0.0, n.key))
    return {
        "source": dict(source),
        "hierarchy": HIERARCHY,
        "counts": {
            "tasks": len({n.task for n in nodes}),
            "l1": sum(1 for n in nodes if n.level == 1),
            "l2": sum(1 for n in nodes if n.level == 2),
            "l3": sum(1 for n in nodes if n.level == 3),
        },
        "nodes": [n.record() for n in nodes],
    }


def identity_map(nodes: list[SourceNode]) -> dict[str, str]:
    """page id → key, the sidecar this sync writes after a successful upload."""
    return {n.page_id: n.key for n in nodes}


def normalise(text: str) -> str:
    """Collapse whitespace runs, so a reflow or a double space is not an edit.

    Public because the line-break repair script needs the same test: it may
    only overwrite a Notion definition that still matches the artifact word for
    word.
    """
    return re.sub(r"\s+", " ", text or "").strip()


@dataclass
class Change:
    """One node-level difference between the live artifact and the candidate."""

    key: str
    kind: str          # definition | question | name
    before: str
    after: str


@dataclass
class Diff:
    """What a sync would do to the live artifact."""

    added: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    renamed: list[tuple[str, str]] = field(default_factory=list)
    changed: list[Change] = field(default_factory=list)
    whitespace_only: list[Change] = field(default_factory=list)
    line_breaks_lost: list[Change] = field(default_factory=list)

    @property
    def has_key_moves(self) -> bool:
        """Renames re-key stored analysis, so they gate the upload."""
        return bool(self.renamed)

    @property
    def is_empty(self) -> bool:
        return not (self.added or self.removed or self.renamed or self.changed
                    or self.whitespace_only or self.line_breaks_lost)

    @property
    def is_cosmetic(self) -> bool:
        """Nothing but spacing differs — line-break losses do not count.

        A list flattened into one paragraph still reads, but it is a real loss
        of structure in prose that becomes an analyst prompt, and the fix is in
        Notion rather than here.
        """
        return bool(self.whitespace_only) and not (
            self.added or self.removed or self.renamed or self.changed
            or self.line_breaks_lost
        )

    def summary(self) -> str:
        return (
            f"{len(self.added)} added, {len(self.removed)} removed, "
            f"{len(self.renamed)} renamed, {len(self.changed)} changed, "
            f"{len(self.whitespace_only)} whitespace-only, "
            f"{len(self.line_breaks_lost)} line-breaks-lost"
        )


def classify(
    current: dict[str, Any],
    nodes: list[SourceNode],
    identity: dict[str, str] | None = None,
) -> Diff:
    """Classify the candidate against the live artifact.

    ``identity`` maps Notion page id → the key that page had last time. With
    it, a renamed node is reported as a rename; without it (a first run) a
    rename is indistinguishable from an add plus a remove, and is reported that
    way — which is why the sidecar is written on every successful sync.
    """
    identity = identity or {}
    before = {
        node_key((r.get("task"), r.get("l1"), r.get("l2"), r.get("l3"))): r
        for r in current.get("nodes") or []
    }
    after = {n.key: n for n in nodes}
    diff = Diff()

    renamed_from: dict[str, str] = {}
    for node in nodes:
        was = identity.get(node.page_id)
        if was and was != node.key and was in before:
            renamed_from[node.key] = was
            diff.renamed.append((was, node.key))

    for key, node in after.items():
        old_key = renamed_from.get(key, key)
        old = before.get(old_key)
        if old is None:
            diff.added.append(key)
            continue
        for kind, new_value in (
            ("name", node.name),
            ("definition", node.definition),
            ("question", node.question),
        ):
            old_value = old.get(kind) or ""
            if old_value == new_value:
                continue
            change = Change(key=key, kind=kind, before=old_value, after=new_value)
            if normalise(old_value) != normalise(new_value):
                diff.changed.append(change)
            elif old_value.count("\n") > new_value.count("\n"):
                # Same words, but structure lost: a list collapsed into a
                # paragraph. Counted rather than tested with `in`, because a
                # PARTLY flattened list still holds a newline — `a\nb\nc`
                # becoming `a\nb c` would otherwise read as cosmetic and let
                # the candidate through without --allow-line-break-loss.
                # Notion holds these in a single run with no newlines, so the
                # breaks were lost on the import there; restoring them is an
                # edit in Notion, not something this sync can undo.
                diff.line_breaks_lost.append(change)
            else:
                diff.whitespace_only.append(change)

    accounted = set(after) | {old for old, _ in diff.renamed}
    diff.removed.extend(sorted(k for k in before if k not in accounted))
    diff.added.sort()
    return diff
