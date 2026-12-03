"""Humanitarian analysis taxonomy — Task → Level 1 → Level 2 → Level 3.

Source of truth for the analysis module's *sections* and their per-node
**analytical questions**. Loaded from the ``taxonomy.json`` artifact — a
generated copy of the framework owner's taxonomy: 3 Tasks, 22 L1, 97 L2, 576
L3, every node with a Definition and an Analytical Question.

The analysis module fans out over the nodes **at the configured depth**
(``L1`` by default — one analyst call per L1; ``L2``/``L3`` on request). The
node's Analytical Question is the analysis question the analyst must answer and
the seed of its RAG query. This taxonomy is the superset/reorg that supersedes
the legacy 22-row first-level analysis-questions CSV.

The artifact is NOT in this repository — see :mod:`clear_pipeline.artifacts`.
It is fetched once from the private S3 artifact store (or from
``CLEAR_ARTIFACTS_DIR``) and cached, so this module stays unit-testable without
Dagster or a DB. If the taxonomy changes, regenerate it from the owner's current
copy — **not** from a partner spreadsheet committed to a repository, which is
what clear #1806 removed from this repository's history (clear-home ADR-0002).
The artifact's ``source`` block records that provenance; the loader validates
the declared counts on load.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from functools import lru_cache
from typing import Literal

from clear_pipeline import artifacts

Depth = Literal["L1", "L2", "L3"]

_DEPTH_TO_LEVEL: dict[Depth, int] = {"L1": 1, "L2": 2, "L3": 3}
_LEVEL_TO_DEPTH: dict[int, Depth] = {1: "L1", 2: "L2", 3: "L3"}

_ARTIFACT = "taxonomy.json"


def _slugify(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", value.strip().lower()).strip("_")


def node_key(path: Iterable[str | None]) -> str:
    """The stable slug id for a node path (Task → … → the node's own label).

    Public because the Notion sync must derive keys exactly as the loader does:
    these keys are persisted outside this artifact (clear-api's
    ``taxonomyNodeKeys``, the per-node deep-dive rows, and
    ``data.taxonomy.<task>.<node_key>``), so two implementations drifting apart
    would silently re-key stored analysis.
    """
    return "/".join(_slugify(p) for p in path if p)


@dataclass(frozen=True)
class TaxonomyNode:
    """One node in the taxonomy at a given level.

    ``l1``/``l2``/``l3`` give the full path (``l2``/``l3`` None above that
    level); ``name`` is this node's own label. ``question`` is the Analytical
    Question — the analysis question the analyst answers for this node.
    """

    task: str
    level: int
    name: str
    l1: str
    l2: str | None
    l3: str | None
    definition: str
    question: str

    @property
    def depth(self) -> Depth:
        return _LEVEL_TO_DEPTH[self.level]

    @property
    def path(self) -> tuple[str, ...]:
        """Task → … → this node's label (length = level + 1)."""
        return tuple(x for x in (self.task, self.l1, self.l2, self.l3) if x)

    @property
    def key(self) -> str:
        """Stable slug id, used to content-address this node's artifacts."""
        return node_key(self.path)

    @property
    def parent_key(self) -> str | None:
        """Slug of the parent node (the node one level up); None for L1."""
        if self.level == 1:
            return None
        return node_key(self.path[:-1])


def _node_from_record(rec: dict) -> TaxonomyNode:
    return TaxonomyNode(
        task=rec["task"],
        level=int(rec["level"]),
        name=rec["name"],
        l1=rec["l1"],
        l2=rec.get("l2"),
        l3=rec.get("l3"),
        definition=rec.get("definition", ""),
        question=rec.get("question", ""),
    )


@lru_cache(maxsize=1)
def _load() -> tuple[TaxonomyNode, ...]:
    doc = artifacts.load_json(_ARTIFACT)
    nodes = tuple(_node_from_record(r) for r in doc["nodes"])

    # Validate against the declared counts so a bad regeneration fails loudly
    # rather than silently dropping sections.
    counts = doc.get("counts", {})
    by_level = {lvl: sum(1 for n in nodes if n.level == lvl) for lvl in (1, 2, 3)}
    expected = {1: counts.get("l1"), 2: counts.get("l2"), 3: counts.get("l3")}
    for lvl, exp in expected.items():
        if exp is not None and by_level[lvl] != exp:
            raise ValueError(
                f"{_ARTIFACT} level-{lvl} count mismatch: declared {exp}, found {by_level[lvl]}"
            )
    n_tasks = len({n.task for n in nodes})
    if counts.get("tasks") is not None and n_tasks != counts["tasks"]:
        raise ValueError(
            f"{_ARTIFACT} task count mismatch: declared {counts['tasks']}, found {n_tasks}"
        )
    missing = [n.key for n in nodes if not n.question]
    if missing:
        raise ValueError(f"{_ARTIFACT} nodes missing an analytical question: {missing[:5]}")
    return nodes


def get_taxonomy() -> tuple[TaxonomyNode, ...]:
    """All taxonomy nodes across every level (L1 + L2 + L3)."""
    return _load()


def tasks() -> tuple[str, ...]:
    """The top-level Task groupings, in first-seen order."""
    seen: dict[str, None] = {}
    for n in _load():
        seen.setdefault(n.task, None)
    return tuple(seen)


def nodes_at_depth(depth: Depth | int) -> tuple[TaxonomyNode, ...]:
    """Nodes at the given analysis depth — the fan-out set.

    ``depth`` accepts ``"L1"``/``"L2"``/``"L3"`` or ``1``/``2``/``3``.
    """
    level = depth if isinstance(depth, int) else _DEPTH_TO_LEVEL[depth]
    if level not in (1, 2, 3):
        raise ValueError(f"unsupported depth {depth!r} — expected L1/L2/L3 or 1/2/3")
    return tuple(n for n in _load() if n.level == level)


def l1_nodes() -> tuple[TaxonomyNode, ...]:
    """The 22 Level-1 nodes — the universal default fan-out (depth = L1)."""
    return nodes_at_depth(1)


def _by_key() -> dict[str, TaxonomyNode]:
    return {n.key: n for n in _load()}


def node_by_key(key: str) -> TaxonomyNode | None:
    return _by_key().get(key)


def parent_of(node: TaxonomyNode) -> TaxonomyNode | None:
    """The node one level up, or None for an L1 node."""
    pk = node.parent_key
    return _by_key().get(pk) if pk else None


def children_of(node: TaxonomyNode) -> tuple[TaxonomyNode, ...]:
    """Direct children (one level deeper) of this node."""
    prefix = node.key + "/"
    return tuple(
        n for n in _load() if n.level == node.level + 1 and n.key.startswith(prefix)
    )


def resolve_selection(keys: Iterable[str] | None) -> tuple[TaxonomyNode, ...]:
    """Resolve a user's node selection to the generation fan-out set.

    The fan-out is the **selection frontier** — the most-specific selected nodes.
    A selected node that has *another selected node beneath it* is only the
    navigation path, not a generated leaf; a selected node with no selected
    descendant IS a leaf and gets generated. So:

    - select ``…/injured`` (L2) + its two L3 children → the **two L3 leaves**
      (Injured is path only);
    - select ``…/injured`` (L2) alone → **Injured** (it is the leaf).

    An empty/None selection returns the default L1 fan-out (:func:`l1_nodes`), so
    the country-default analysis is unchanged.

    Raises :class:`ValueError` listing any keys that are not taxonomy nodes, so a
    bad on-demand selection fails the request terminally rather than silently
    generating nothing. Order is deterministic (level, then key) so the fan-out
    and its metadata are stable.
    """
    selected = [k for k in (keys or []) if k]
    if not selected:
        return l1_nodes()
    by_key = _by_key()
    unknown = sorted({k for k in selected if k not in by_key})
    if unknown:
        raise ValueError(f"unknown taxonomy node keys: {unknown[:10]}")
    sel = set(selected)
    frontier = [
        by_key[k]
        for k in sel
        if not any(other != k and other.startswith(k + "/") for other in sel)
    ]
    return tuple(sorted(frontier, key=lambda n: (n.level, n.key)))
