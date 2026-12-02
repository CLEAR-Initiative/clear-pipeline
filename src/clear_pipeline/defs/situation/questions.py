"""First-level analysis questions for the situation module.

Questions are the source of truth for both RAG retrieval queries and
generation prompts. Generators must not invent parallel topic prompts —
look up the question by schema key instead.

Loaded from the ``analysis_questions_first_level.json`` artifact (not in this
repository — see :mod:`clear_pipeline.artifacts`), a generated copy of the
**generated copy** of the framework's question set. It replaced the two CSVs
the framework owner committed in ``0bfce7f``, which were partner working
documents and were removed from this repository and its history by clear
#1806 (clear-home ADR-0002). The JSON carries its own provenance in
``_generated``; regenerate it from the owner's current question set, never
from a spreadsheet or CSV committed to a repository.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from clear_pipeline import artifacts

# Not in this repository: the question text is partner-derived and lives in the
# private S3 artifact store (clear #1806). An explicit `path` still wins, which
# is how the tests feed their own rows.
_ARTIFACT = "analysis_questions_first_level.json"

# Map question-set ``name`` → pipeline schema keys. Every first-level row must
# appear here so generators can look up analysis questions by schema key.
_CONTEXT_NAME_TO_KEY: dict[str, str] = {
    "Demographics": "demographics",
    "Political": "political",
    "Economy": "economy",
    "Socio culture": "socio_culture",
    "Security": "security",
    "Legal and policy": "legal_policy",
    "Infrastructure & technology": "infrastructure",
    "Environment": "environment",
    "Humanitarian Coordination": "humanitarian_coordination",
}

_SITUATION_NAME_TO_COMPONENT: dict[str, str] = {
    "Displacement": "displacement",
    "Shock-Event": "hazards_and_vulnerabilities",
    "Humanitarian Access": "humanitarian_access",
}

_SECTOR_NAME_TO_KEY: dict[str, str] = {
    "Agriculture": "agriculture",
    "Education": "education",
    "Food Security": "food_security",
    "Health": "health",
    "Livelihoods": "livelihoods",
    "Logistics": "logistics",
    "Nutrition": "nutrition",
    "Protection": "protection",
    "Shelter": "shelter",
    "WASH": "wash",
}

# Single taxonomy source for generators / changes digests. Order matches
# the maps above (insertion order) and the dashboard tab layout.
CONTEXT_DOMAIN_KEYS: tuple[str, ...] = tuple(_CONTEXT_NAME_TO_KEY.values())
SECTOR_KEYS: tuple[tuple[str, str], ...] = tuple(
    (key, name) for name, key in _SECTOR_NAME_TO_KEY.items()
)
SECTOR_SCHEMA_KEYS: tuple[str, ...] = tuple(key for key, _ in SECTOR_KEYS)

_REQUIRED_KEYS = ("pillar_type", "name", "question")


@dataclass(frozen=True)
class AnalysisQuestion:
    """One first-level analysis question from the framework question set."""

    pillar_type: str
    name: str
    question: str
    # Pipeline schema / component key when this row maps to an existing field.
    schema_key: str | None = None


def _schema_key_for(pillar_type: str, name: str) -> str | None:
    pt = pillar_type.strip().lower()
    if pt == "context pillar":
        return _CONTEXT_NAME_TO_KEY.get(name)
    if pt == "situation analysis pillar":
        return _SITUATION_NAME_TO_COMPONENT.get(name)
    if pt == "sector":
        return _SECTOR_NAME_TO_KEY.get(name)
    return None


def load_analysis_questions(path: Path | str | None = None) -> list[AnalysisQuestion]:
    """Read the first-level question set (no answer field)."""
    if path:
        data_path: Path | str = Path(path)
        with Path(path).open(encoding="utf-8") as f:
            doc = json.load(f)
    else:
        data_path = _ARTIFACT
        doc = artifacts.load_json(_ARTIFACT)
    raw_rows = doc.get("questions") if isinstance(doc, dict) else None
    if not isinstance(raw_rows, list):
        raise ValueError(
            f"analysis questions file missing a 'questions' list; got "
            f"{type(raw_rows).__name__} in {data_path}"
        )
    rows: list[AnalysisQuestion] = []
    for raw in raw_rows:
        if not isinstance(raw, dict) or not set(_REQUIRED_KEYS).issubset(raw):
            raise ValueError(
                f"analysis question missing required keys {list(_REQUIRED_KEYS)}; "
                f"got {sorted(raw) if isinstance(raw, dict) else raw!r} in {data_path}"
            )
        pillar_type = (raw.get("pillar_type") or "").strip()
        name = (raw.get("name") or "").strip()
        question = (raw.get("question") or "").strip()
        if not (pillar_type and name and question):
            continue
        rows.append(
            AnalysisQuestion(
                pillar_type=pillar_type,
                name=name,
                question=question,
                schema_key=_schema_key_for(pillar_type, name),
            )
        )
    return rows


@lru_cache(maxsize=1)
def _cached_questions() -> tuple[AnalysisQuestion, ...]:
    return tuple(load_analysis_questions())


def get_analysis_questions() -> list[AnalysisQuestion]:
    """Cached default-file load used by generators at runtime."""
    return list(_cached_questions())


def question_for_schema_key(schema_key: str) -> AnalysisQuestion | None:
    """Return the analysis question mapped to a pipeline schema key."""
    for q in get_analysis_questions():
        if q.schema_key == schema_key:
            return q
    return None


def context_questions_by_key() -> dict[str, AnalysisQuestion]:
    """``demographics`` → question, for every mapped context pillar."""
    return {
        q.schema_key: q
        for q in get_analysis_questions()
        if q.schema_key and q.pillar_type.lower() == "context pillar"
    }


def situation_questions() -> list[AnalysisQuestion]:
    """Situation-analysis pillar questions (displacement, shock, access)."""
    return [
        q
        for q in get_analysis_questions()
        if q.pillar_type.lower() == "situation analysis pillar"
    ]


def sector_question_for(schema_key: str) -> AnalysisQuestion | None:
    """Analysis question for one SAF sector key (e.g. ``food_security``)."""
    q = question_for_schema_key(schema_key)
    if q is not None and q.pillar_type.lower() == "sector":
        return q
    return None


def rag_query_for(
    country_name: str,
    question: AnalysisQuestion | None,
    *,
    fallback: str = "",
) -> str:
    """Build a knowledgebase search query from an analysis question.

    The question text is the retrieval input; the country name scopes the
    semantic match geographically. Falls back to ``fallback`` only when no
    question is mapped.
    """
    if question is not None and question.question:
        return f"{country_name} {question.question}".strip()
    return f"{country_name} {fallback}".strip()


def rag_query_for_schema_key(
    country_name: str,
    schema_key: str,
    *,
    fallback: str = "",
) -> str:
    """Convenience: look up the question for ``schema_key``, then
    ``rag_query_for``."""
    return rag_query_for(
        country_name,
        question_for_schema_key(schema_key),
        fallback=fallback or schema_key.replace("_", " "),
    )


def format_question_block(question: AnalysisQuestion | None, *, fallback_topic: str) -> str:
    """Minimal prompt fragment: the analysis question, nothing else."""
    if question is None:
        return f"QUESTION: {fallback_topic}"
    return f"QUESTION ({question.name}):\n{question.question}"
