"""C-1816 — narrative role eval: claude-sonnet-4-6 vs claude-sonnet-5-5.

The narrative role generates the situation-analysis prose components. It splits
into RETRIEVAL (clear-api RAG over the KB — uses the embedding model, unchanged
by this PR) and GENERATION (the narrative LLM — the ONLY thing sonnet-4-6→5-5
changes). This eval isolates the GENERATION half: it builds a prod-shaped
``RAGContext`` from real eval-report chunks (synthetic but realistic retrieved
evidence) and runs the production generator ``run_bullet_component_from_rag``
over the real component specs (``_HAZARDS_SPEC``, ``_ACCESS_SPEC``), so the real
system/user prompts and schemas are exercised — no clear-api/KB stand-up needed,
and nothing about retrieval (which the swap doesn't touch) is in scope.

Candidate (sonnet-5-5) vs oracle (sonnet-4-6), scored by ``voyage-3-large``
cosine over each component's flattened prose. Override models with
EVAL_OLD_MODEL / EVAL_NEW_MODEL (both = claude-sonnet-4-6 → self-consistency
baseline).

(_DISPLACEMENT_SPEC is deliberately excluded: its assembly step calls clear-api
for the displacement map, which isn't available offline.)

Run from the repo root:
    .venv/bin/python evals/model_bump/narrative_eval.py
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv

REPO = Path(__file__).resolve().parents[2]
load_dotenv(REPO / ".env")
sys.path.insert(0, str(REPO / "src"))

from clear_pipeline.defs.analysis.rag_helper import _context_from_hits  # noqa: E402
from clear_pipeline.defs.evals import runner as _runner  # noqa: E402
from clear_pipeline.defs.evals.scoring import _cosine  # noqa: E402
from clear_pipeline.defs.situation.generate_component import (  # noqa: E402
    run_bullet_component_from_rag,
)
from clear_pipeline.defs.situation.narrative import (  # noqa: E402
    _ACCESS_SPEC,
    _HAZARDS_SPEC,
)
from clear_pipeline.providers import make_embedding_provider, make_llm_provider  # noqa: E402

OLD, NEW = "oracle", "candidate"
MODEL = {
    OLD: os.environ.get("EVAL_OLD_MODEL", "claude-sonnet-4-6"),
    NEW: os.environ.get("EVAL_NEW_MODEL", "claude-sonnet-5-5"),
}
# USD per 1M tokens (in, out).
_PRICES = {"claude-sonnet-4-6": (3.00, 15.00), "claude-sonnet-5-5": (2.00, 10.00)}
SPECS = [("hazards", _HAZARDS_SPEC), ("access", _ACCESS_SPEC)]
# Reports whose chunks stand in for retrieved evidence (text-rich, figure-light).
EVIDENCE_REPORTS = ["Sudan Country Brief 202606", "Sudan_Crisis__Period__29_06_26_-_05_07_26"]
MAX_CHUNKS = int(os.environ.get("EVAL_NARRATIVE_CHUNKS", "16"))


def _label(run: str) -> str:
    return f"{run} ({MODEL[run]})"


def _anthropic_env(model: str) -> None:
    os.environ["LLM_NARRATIVE_PROVIDER"] = "anthropic"
    os.environ["LLM_NARRATIVE_MODEL"] = model
    key = (
        os.environ.get("ANTHROPIC_API_KEY")
        or os.environ.get("LLM_NARRATIVE_API_KEY")
        or os.environ.get("LLM_DATAPOINTS_API_KEY")
    )
    if key:
        os.environ["LLM_NARRATIVE_API_KEY"] = key


def _cost(usage: dict, model: str) -> float:
    pin, pout = _PRICES.get(model, (0.0, 0.0))
    return usage.get("input_tokens", 0) / 1e6 * pin + usage.get("output_tokens", 0) / 1e6 * pout


def _flatten(obj) -> str:
    """Prose leaves only — skip id/index fields so the synthetic [Rn] report ids
    (identical across both models) don't inflate the cosine."""
    out: list[str] = []

    def rec(o, key=""):
        if isinstance(o, str):
            if o.strip() and not key.endswith("ids") and "report_id" not in key:
                out.append(o.strip())
        elif isinstance(o, dict):
            for k, v in o.items():
                rec(v, k)
        elif isinstance(o, list):
            for v in o:
                rec(v, key)

    rec(obj)
    return " ".join(out)


def _build_rag():
    corpus = {r.report_id: r for r in _runner.build_corpus()}
    hits: list[dict] = []
    for rid in EVIDENCE_REPORTS:
        rep = corpus.get(rid)
        if rep is None:
            continue
        for ch in rep.chunks[: MAX_CHUNKS // len(EVIDENCE_REPORTS)]:
            hits.append({
                "reportId": f"{rid[:24]}#{ch['chunk_index']}",
                "reportTitle": rid,
                "publishedAt": "2026-07-01",
                "chunkText": ch["text"],
                "pageStart": ch.get("page_start"),
                "pageEnd": ch.get("page_end"),
            })
    return _context_from_hits(hits)


def run_narrative_eval() -> None:
    print("=" * 72)
    print(f"NARRATIVE role — {_label(OLD)}  vs  {_label(NEW)}")
    print("=" * 72)
    rag = _build_rag()
    print(f"  synthetic RAG context: {rag.hit_count} hits, {len(rag.contributing_report_ids)} reports")
    if rag.is_empty:
        print("  (no evidence — abort)")
        return

    out: dict[str, dict[str, str]] = {OLD: {}, NEW: {}}
    usage: dict[str, dict] = {}
    empties: dict[str, list[str]] = {OLD: [], NEW: []}

    for run in (OLD, NEW):
        model = MODEL[run]
        _anthropic_env(model)
        llm = make_llm_provider("narrative")
        assert llm.model == model, f"narrative provider resolved to {llm.model}, wanted {model}"
        t0 = time.monotonic()
        for name, spec in SPECS:
            comp = run_bullet_component_from_rag(
                llm, spec, rag, country_name="Sudan", period_label="2026",
                aggregated=None, cache_key="eval-narrative",
            )
            text = _flatten(comp.model_dump(mode="json"))
            out[run][name] = text
            if len(text) < 20:
                empties[run].append(name)
        usage[run] = dict(llm.total_usage)
        print(f"  {_label(run)}: {len(SPECS)} components, {len(empties[run])} empty, "
              f"{time.monotonic() - t0:.0f}s, tokens={usage[run]}, ${_cost(usage[run], model):.4f}")

    embedder = make_embedding_provider()
    print(f"\n  {'component':<12} {'cosine':>8} {'ora_chars':>10} {'cand_chars':>11}")
    sims = []
    for name, _ in SPECS:
        a, b = out[OLD][name], out[NEW][name]
        if embedder is not None and len(a) >= 20 and len(b) >= 20:
            va = embedder.embed([a], input_type="document")[0].embedding
            vb = embedder.embed([b], input_type="document")[0].embedding
            s = _cosine(va, vb)
            sims.append(s)
            print(f"  {name:<12} {s:>8.4f} {len(a):>10} {len(b):>11}")
        else:
            print(f"  {name:<12} {'  —  ':>8} {len(a):>10} {len(b):>11}")
    overall = sum(sims) / len(sims) if sims else float("nan")
    print(f"\n  OVERALL  mean cosine ({NEW} vs {OLD}) = {overall:.4f}  over {len(sims)} components (voyage-3-large)")
    co, cn = _cost(usage[OLD], MODEL[OLD]), _cost(usage[NEW], MODEL[NEW])
    print(f"  COST per run:  {_label(OLD)} ${co:.4f}   |   {_label(NEW)} ${cn:.4f}   ({co / max(cn, 1e-9):.1f}x)")


if __name__ == "__main__":
    run_narrative_eval()
