"""C-1816 — translate role spot-check: claude-haiku-4-5 vs claude-haiku-5-5, ar/es/fr.

Cyril's gate-1 translation spot-check. Translates a small set of authored
English canonical entities (the field kinds the translate stage actually
handles — event/crisis/location/analysis prose, with NRC SAF sector names,
acronyms, place names and numbers) into Arabic / Spanish / French, through the
PRODUCTION translate call (``translate._system_prompt`` / ``_build_user_prompt``
/ ``complete_text(expects_json=True)`` — the exact body ``_translate_call``
sends), and compares candidate vs oracle two ways:

  - semantic agreement — ``voyage-3-large`` cosine between the oracle's and the
    candidate's translation of the same field+locale (voyage-3-large is
    multilingual, so two faithful translations of one source embed closely);
  - number preservation — every digit-group in the English source must survive
    in the translation (a dropped/garbled figure is a hard humanitarian error).

OLD (oracle) = pre-PR model; NEW (candidate) = PR model. Override with
EVAL_OLD_MODEL / EVAL_NEW_MODEL (set both to claude-haiku-4-5 for the
self-consistency baseline).

Run from the repo root:
    .venv/bin/python evals/model_bump/translate_eval.py
"""

from __future__ import annotations

import os
import re
import sys
import time
from pathlib import Path

from dotenv import load_dotenv

REPO = Path(__file__).resolve().parents[2]
load_dotenv(REPO / ".env")
sys.path.insert(0, str(REPO / "src"))

from clear_pipeline.defs.evals.scoring import _cosine  # noqa: E402
from clear_pipeline.providers import make_embedding_provider  # noqa: E402
from clear_pipeline.providers import make_llm_provider  # noqa: E402
from clear_pipeline.providers.llm import parse_json_object  # noqa: E402
from clear_pipeline.providers.translate import (  # noqa: E402
    _build_user_prompt,
    _call_max_tokens,
    _payload_chars,
    _system_prompt,
)

OLD, NEW = "oracle", "candidate"
MODEL = {
    OLD: os.environ.get("EVAL_OLD_MODEL", "claude-haiku-4-5"),
    NEW: os.environ.get("EVAL_NEW_MODEL", "claude-haiku-5-5"),
}
_PRICES = {"claude-haiku-4-5": (1.00, 5.00), "claude-haiku-5-5": (0.10, 0.50)}
LOCALES = ["ar", "es", "fr"]


def _label(run: str) -> str:
    return f"{run} ({MODEL[run]})"


def _anthropic_env(model: str) -> None:
    os.environ["LLM_TRANSLATE_PROVIDER"] = "anthropic"
    os.environ["LLM_TRANSLATE_MODEL"] = model
    key = (
        os.environ.get("ANTHROPIC_API_KEY")
        or os.environ.get("LLM_TRANSLATE_API_KEY")
        or os.environ.get("LLM_DATAPOINTS_API_KEY")
        or os.environ.get("LLM_NARRATIVE_API_KEY")
    )
    if key:
        os.environ["LLM_TRANSLATE_API_KEY"] = key


def _cost(usage: dict, model: str) -> float:
    pin, pout = _PRICES.get(model, (0.0, 0.0))
    return usage.get("input_tokens", 0) / 1e6 * pin + usage.get("output_tokens", 0) / 1e6 * pout


# Authored canonical entities — the field shapes the translate stage handles.
CASES = [
    {
        "id": "event", "entity_type": "event",
        "canonical": {
            "title": "Clashes displace 12,400 people in El Fasher",
            "description": (
                "Fighting between armed groups in El Fasher, North Darfur, forced an "
                "estimated 12,400 people to flee between 2 and 9 July 2026. OCHA reports "
                "acute Protection and WASH needs; 3 health facilities were damaged."
            ),
        },
        "fields": ["title", "description"],
    },
    {
        "id": "crisis", "entity_type": "crisis",
        "canonical": {
            "summary": (
                "Sudan remains one of the world's largest displacement crises, with "
                "8.2 million people internally displaced as of June 2026. Food Security "
                "and Shelter remain the most severe sector needs across Darfur and Kordofan."
            ),
        },
        "fields": ["summary"],
    },
    {
        "id": "analysis", "entity_type": "analysis",
        "canonical": {
            "situation": (
                "Humanitarian access to Al Rahad locality deteriorated sharply in late "
                "July. WHO and UNHCR suspended two convoys after an incident on the "
                "Kadugli road. An estimated 45,000 residents now lack reliable access to "
                "clean water, a 30 percent increase on the May figure."
            ),
        },
        "fields": ["situation"],
    },
    {
        "id": "location", "entity_type": "location",
        "canonical": {"name": "Al Hugeina", "admin_level_label": "Locality"},
        "fields": ["name", "admin_level_label"],
    },
]


# Map Eastern-Arabic and Persian digits to ASCII so a correctly-localized
# Arabic number is still recognised.
_DIGIT_MAP = str.maketrans("٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹", "01234567890123456789")
# Separators that differ by locale WITHIN a number: comma, dot, space, NBSP,
# narrow NBSP, Arabic thousands separator. Stripping them lets 12,400 / 12.400 /
# 12 400 / ١٢٬٤٠٠ all compare equal — so the check measures a DROPPED figure, not
# a reformatted one.
_SEP_RE = re.compile(r"[,.  ٬ ]")


def _digits_only(text: str) -> str:
    return _SEP_RE.sub("", (text or "").translate(_DIGIT_MAP))


def _numbers(text: str) -> list[str]:
    """Significant figures in the source as bare digit strings (separators
    stripped). Single digits are dropped: they're dates/counts prone to spurious
    substring matches once separators are gone (e.g. '2' inside '2026')."""
    runs = re.findall(r"\d[\d,.   ]*\d|\d", (text or "").translate(_DIGIT_MAP))
    bare = [_SEP_RE.sub("", r) for r in runs]
    return [n for n in bare if len(n) >= 2]


def run_translate_eval() -> None:
    print("=" * 72)
    print(f"TRANSLATE role — {_label(OLD)}  vs  {_label(NEW)}   locales={LOCALES}")
    print("=" * 72)

    # out[run][(case_id, field, locale)] = translated string (or None)
    out: dict[str, dict] = {OLD: {}, NEW: {}}
    usage: dict[str, dict] = {}
    parse_fail: dict[str, int] = {OLD: 0, NEW: 0}

    for run in (OLD, NEW):
        model = MODEL[run]
        _anthropic_env(model)
        llm = make_llm_provider("translate")
        assert llm.model == model, f"translate provider resolved to {llm.model}, wanted {model}"
        t0 = time.monotonic()
        for case in CASES:
            fields, canonical = case["fields"], case["canonical"]
            max_tokens = _call_max_tokens(_payload_chars(canonical, fields), len(LOCALES))
            try:
                text = llm.complete_text(
                    system=_system_prompt(),
                    user=_build_user_prompt(case["entity_type"], canonical, LOCALES, fields),
                    max_tokens=max_tokens, expects_json=True,
                )
                result = parse_json_object(text)
            except Exception as exc:  # noqa: BLE001
                print(f"  ! {run} {case['id']}: call failed — {exc}")
                result = None
            if result is None:
                parse_fail[run] += 1
                result = {}
            for loc in LOCALES:
                loc_data = result.get(loc) if isinstance(result.get(loc), dict) else {}
                for f in fields:
                    v = loc_data.get(f)
                    out[run][(case["id"], f, loc)] = v if isinstance(v, str) and v.strip() else None
        usage[run] = dict(llm.total_usage)
        print(f"  {_label(run)}: {len(CASES)} cases, {parse_fail[run]} parse failures, "
              f"{time.monotonic() - t0:.0f}s, tokens={usage[run]}, ${_cost(usage[run], model):.4f}")

    # Semantic agreement (candidate vs oracle), per locale.
    embedder = make_embedding_provider()
    keys = [k for k in out[OLD] if out[OLD][k] and out[NEW][k]]
    print(f"\n  {'locale':<8} {'mean cosine':>12} {'pairs':>7}")
    all_sims = []
    for loc in LOCALES:
        lk = [k for k in keys if k[2] == loc]
        if embedder is not None and lk:
            va = embedder.embed([out[OLD][k] for k in lk], input_type="document")
            vb = embedder.embed([out[NEW][k] for k in lk], input_type="document")
            sims = [_cosine(x.embedding, y.embedding) for x, y in zip(va, vb, strict=True)]
        else:
            sims = []
        all_sims += sims
        m = sum(sims) / len(sims) if sims else float("nan")
        print(f"  {loc:<8} {m:>12.4f} {len(sims):>7}")
    overall = sum(all_sims) / len(all_sims) if all_sims else float("nan")
    print(f"  {'OVERALL':<8} {overall:>12.4f} {len(all_sims):>7}  (voyage-3-large, {NEW} vs {OLD})")

    # Number preservation — candidate vs the ENGLISH source.
    src = {c["id"]: c["canonical"] for c in CASES}
    for run in (OLD, NEW):
        kept = total = 0
        misses = []
        for (cid, f, loc), v in out[run].items():
            want = _numbers(src[cid].get(f, ""))
            if not want:
                continue
            total += 1
            hay = _digits_only(v) if v is not None else ""
            if v is not None and all(n in hay for n in want):
                kept += 1
            elif v is not None:
                misses.append(f"{cid}.{f}/{loc}")
        rate = kept / total if total else float("nan")
        print(f"  number-preservation {_label(run)}: {kept}/{total} = {rate:.2%}"
              + (f"  (misses: {', '.join(misses[:6])})" if misses else ""))

    co, cn = _cost(usage[OLD], MODEL[OLD]), _cost(usage[NEW], MODEL[NEW])
    print(f"\n  COST per run:  {_label(OLD)} ${co:.4f}   |   {_label(NEW)} ${cn:.4f}   ({co / max(cn, 1e-9):.1f}x)")


if __name__ == "__main__":
    run_translate_eval()
