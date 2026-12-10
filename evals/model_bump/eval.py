"""C-1816 — datapoints + vision role eval: claude-haiku-4-5 vs claude-haiku-5-5.

Real-reports-vs-oracle over the 6-report corpus in ``evals/reports/``, the same
method the context-role eval on clear-infra PR #129 used (semantic cosine over
``voyage-3-large``), reusing the PRODUCTION step functions so the eval measures
the real prompts and schemas, not a re-implementation:

  - datapoints → ``defs/evals/runner.run_datapoints`` (the real ``DOMAINS`` loop,
                 ``datapoints_extract._run_domain``), scored with the production
                 ``defs/evals/scoring.score_datapoints`` (numeric-leaf agreement).
  - publisher  → a direct replica of ``datapoints_extract._identify_publisher``
                 (``max_tokens=200``), run on both models to test the C-1816
                 gate-3 truncation risk on Haiku 5.5 DIRECTLY (a cut-off tool
                 call surfaces as ``TruncatedResponseError``).
  - vision     → a replica of ``providers.vision.transcribe_figure`` (same
                 ``_SYSTEM`` / ``_user_prompt`` / ``FigureTranscription`` /
                 ``max_tokens=2048``), over figures rendered from each PDF with
                 the production ``pdf_regions`` + ``pdf_render`` path; scored by
                 ``voyage-3-large`` cosine over ``flatten_transcription``.

OLD (oracle) = the pre-PR prod model; NEW (candidate) = the PR model. Per the
PR #129 diff both datapoints and vision move claude-haiku-4-5 -> claude-haiku-5-5.

Investigation tooling — NOT production code, not wired into any Dagster asset.

Run from the repo root:
    .venv/bin/python evals/model_bump/eval.py            # datapoints + vision
    .venv/bin/python evals/model_bump/eval.py --datapoints
    .venv/bin/python evals/model_bump/eval.py --vision
    .venv/bin/python evals/model_bump/eval.py --smoke    # 1 report, NEW only, cheap plumbing check

Env (from .env): the datapoints/narrative Anthropic key and EMBEDDING_* (voyage).
Caps: EVAL_MAX_REPORTS, EVAL_MAX_FIGURES_PER_REPORT (default 6).
"""

from __future__ import annotations

import io
import logging
import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv

REPO = Path(__file__).resolve().parents[2]
load_dotenv(REPO / ".env")
sys.path.insert(0, str(REPO / "src"))

logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
log = logging.getLogger("model_bump_eval")

from clear_pipeline.defs.evals import runner as _runner  # noqa: E402
from clear_pipeline.defs.evals.scoring import score_datapoints  # noqa: E402
from clear_pipeline.defs.knowledgebase import datapoints_extract as _dp  # noqa: E402
from clear_pipeline.providers import make_embedding_provider, make_llm_provider  # noqa: E402
from clear_pipeline.providers import vision as _vision  # noqa: E402
from clear_pipeline.providers.llm import TruncatedResponseError  # noqa: E402
from clear_pipeline.providers.pdf_regions import detect_figure_regions, pad_bbox  # noqa: E402
from clear_pipeline.providers.pdf_render import render_region_png  # noqa: E402

# Run labels are decoupled from the model string so a self-consistency baseline
# (same model twice) doesn't collide output dicts to one key. Override the models
# with EVAL_OLD_MODEL / EVAL_NEW_MODEL (e.g. both = claude-haiku-4-5 for the
# oracle-vs-itself nondeterminism baseline).
OLD = "oracle"       # run label
NEW = "candidate"    # run label
MODEL = {
    OLD: os.environ.get("EVAL_OLD_MODEL", "claude-haiku-4-5"),  # pre-PR prod model
    NEW: os.environ.get("EVAL_NEW_MODEL", "claude-haiku-5-5"),  # PR #129 model
}
# USD per 1M tokens (in, out), from the claude-api model table.
_PRICES = {"claude-haiku-4-5": (1.00, 5.00), "claude-haiku-5-5": (0.10, 0.50),
           "claude-sonnet-4-6": (3.00, 15.00), "claude-sonnet-5-5": (2.00, 10.00)}

MAX_FIGS = int(os.environ.get("EVAL_MAX_FIGURES_PER_REPORT", "6"))


def _label(run: str) -> str:
    return f"{run} ({MODEL[run]})"


def _anthropic_env(role: str, model: str) -> None:
    """Point a role at an Anthropic model for this process, reusing whichever
    Anthropic key the .env already carries (never printed)."""
    os.environ[f"LLM_{role.upper()}_PROVIDER"] = "anthropic"
    os.environ[f"LLM_{role.upper()}_MODEL"] = model
    # A plain ANTHROPIC_API_KEY (export before running) wins, so a valid key can
    # be supplied without editing .env; else fall back to the role keys in .env.
    key = (
        os.environ.get("ANTHROPIC_API_KEY")
        or os.environ.get(f"LLM_{role.upper()}_API_KEY")
        or os.environ.get("LLM_DATAPOINTS_API_KEY")
        or os.environ.get("LLM_NARRATIVE_API_KEY")
        or os.environ.get("LLM_EXTRACTION_API_KEY")
    )
    if key:
        os.environ[f"LLM_{role.upper()}_API_KEY"] = key


def _cost(usage: dict, model: str) -> float:
    pin, pout = _PRICES.get(model, (0.0, 0.0))
    return usage.get("input_tokens", 0) / 1e6 * pin + usage.get("output_tokens", 0) / 1e6 * pout


def _run_publisher(provider, doc_text: str) -> tuple[object | None, bool]:
    """Replica of ``_identify_publisher``'s LLM call, but lets a cut-off
    (TruncatedResponseError) surface instead of being swallowed. Returns
    (guess_or_None, truncated?)."""
    head = (doc_text or "").strip()[: _dp._PUBLISHER_TEXT_CHARS]
    if not head:
        return None, False
    try:
        g = provider.complete_structured(
            system=_dp._PUBLISHER_SYSTEM, user=head,
            schema=_dp._PublisherGuess, max_tokens=200,
        )
        return g, False
    except TruncatedResponseError:
        return None, True
    except Exception as exc:  # noqa: BLE001
        log.warning("publisher call failed: %s", exc)
        return None, False


# ── datapoints ───────────────────────────────────────────────────────

def run_datapoints_eval(reports) -> None:
    print("\n" + "=" * 72)
    print(f"DATAPOINTS role — {_label(OLD)}  vs  {_label(NEW)}")
    print("=" * 72)
    outputs: dict[str, dict[str, dict]] = {OLD: {}, NEW: {}}
    usage: dict[str, dict] = {}
    truncations: dict[str, list[str]] = {OLD: [], NEW: []}
    fails: dict[str, int] = {OLD: 0, NEW: 0}

    for run in (OLD, NEW):
        model = MODEL[run]
        _anthropic_env("datapoints", model)
        provider = _runner.reference_provider("datapoints")
        assert provider.model == model, f"provider resolved to {provider.model}, wanted {model}"
        t0 = time.monotonic()
        for r in reports:
            merged, stats = _runner.run_datapoints(provider, r)
            outputs[run][r.report_id] = merged
            fails[run] += stats.failed
            for e in stats.errors:
                if "max_tokens" in e or "Truncated" in e:
                    truncations[run].append(f"{r.report_id}: {e}")
            _, trunc = _run_publisher(provider, r.doc_text)
            if trunc:
                truncations[run].append(f"{r.report_id}: _identify_publisher (max_tokens=200)")
        usage[run] = dict(provider.total_usage)
        print(f"  {_label(run)}: {len(reports)} reports, {fails[run]} domain-call failures, "
              f"{time.monotonic() - t0:.0f}s, tokens={usage[run]}, ${_cost(usage[run], model):.4f}")

    # Score candidate (NEW) against oracle (OLD), per report.
    print(f"\n  {'report':<46} {'fig_f1':>7} {'val_agree':>9} {'dom_parity':>10} {'ref/cand':>10}")
    f1s, vas, parities = [], [], []
    for r in reports:
        s = score_datapoints(outputs[OLD][r.report_id], outputs[NEW][r.report_id])
        ff, va, dp = s["figure_f1"], s["value_agreement"], s["domain_presence_parity"]
        if ff is not None:
            f1s.append(ff); vas.append(va)
        parities.append(dp)
        ff_s = f"{ff:.3f}" if ff is not None else "  —  "
        va_s = f"{va:.3f}" if va is not None else "  —  "
        print(f"  {r.report_id[:46]:<46} {ff_s:>7} {va_s:>9} {dp:>10.3f} "
              f"{s['reference_figures']}/{s['candidate_figures']:>4}")
    mean = lambda xs: sum(xs) / len(xs) if xs else float("nan")  # noqa: E731
    print(f"\n  OVERALL  figure_f1={mean(f1s):.4f}  value_agreement={mean(vas):.4f}  "
          f"domain_presence_parity={mean(parities):.4f}  ({NEW} vs {OLD})")
    co, cn = _cost(usage[OLD], MODEL[OLD]), _cost(usage[NEW], MODEL[NEW])
    print(f"  COST per run:  {_label(OLD)} ${co:.4f}   |   {_label(NEW)} ${cn:.4f}"
          f"   ({co / max(cn, 1e-9):.1f}x)")
    for run in (OLD, NEW):
        if truncations[run]:
            print(f"\n  ⚠ TRUNCATIONS on {_label(run)} (gate-3 signal): {len(truncations[run])}")
            for t in truncations[run]:
                print(f"      {t}")
        else:
            print(f"  ✓ no truncations on {_label(run)}")


# ── vision ───────────────────────────────────────────────────────────

def _render_figures(report_id: str) -> list[tuple[bytes, str, str]]:
    """(png_bytes, kind_hint, page_context) for up to MAX_FIGS figures in a PDF,
    via the production detect+pad+render path."""
    import pdfplumber

    pdf_path = next((REPO / "evals" / "reports").glob(f"{report_id}.pdf"), None)
    if pdf_path is None:
        # report_id is the stem; match the real filename.
        pdf_path = next(p for p in (REPO / "evals" / "reports").glob("*.pdf") if p.stem == report_id)
    figs: list[tuple[bytes, str, str]] = []
    with pdfplumber.open(io.BytesIO(pdf_path.read_bytes())) as pdf:
        for page in pdf.pages:
            if len(figs) >= MAX_FIGS:
                break
            ctx = (page.extract_text() or "")[:800]
            for region in detect_figure_regions(page):
                if len(figs) >= MAX_FIGS:
                    break
                bbox = pad_bbox(region.bbox, float(page.width), float(page.height))
                try:
                    png = render_region_png(page, bbox, is_full_page=getattr(region, "is_full_page", False))
                except Exception as exc:  # noqa: BLE001
                    log.warning("render failed %s p%s: %s", report_id, page.page_number, exc)
                    continue
                figs.append((png, getattr(region, "kind", None) or "image", ctx))
    return figs


def run_vision_eval(reports) -> None:
    print("\n" + "=" * 72)
    print(f"VISION role — {_label(OLD)}  vs  {_label(NEW)}  (max {MAX_FIGS} figs/report)")
    print("=" * 72)
    corpus_figs: list[tuple[str, bytes, str, str]] = []
    for r in reports:
        for png, hint, ctx in _render_figures(r.report_id):
            corpus_figs.append((r.report_id, png, hint, ctx))
    print(f"  rendered {len(corpus_figs)} figures across {len(reports)} reports")
    if not corpus_figs:
        print("  (no figures detected — vision eval skipped)")
        return

    flat: dict[str, list[str | None]] = {OLD: [], NEW: []}
    usage: dict[str, dict] = {}
    fails: dict[str, int] = {OLD: 0, NEW: 0}
    truncs: dict[str, int] = {OLD: 0, NEW: 0}
    for run in (OLD, NEW):
        model = MODEL[run]
        _anthropic_env("vision", model)
        provider = make_llm_provider("vision")
        assert provider.model == model, f"vision provider resolved to {provider.model}, wanted {model}"
        t0 = time.monotonic()
        for _rid, png, hint, ctx in corpus_figs:
            try:
                t = provider.complete_structured(
                    system=_vision._SYSTEM, user=_vision._user_prompt(hint, ctx),
                    schema=_vision.FigureTranscription, max_tokens=2048,
                    images=[("image/png", png)],
                )
                flat[run].append(_vision.flatten_transcription(t))
            except TruncatedResponseError:
                truncs[run] += 1; flat[run].append(None)
            except Exception as exc:  # noqa: BLE001
                fails[run] += 1; flat[run].append(None)
                log.warning("vision call failed on %s: %s", model, exc)
        usage[run] = dict(provider.total_usage)
        print(f"  {_label(run)}: {len(corpus_figs)} figs, {fails[run]} failures, {truncs[run]} truncations, "
              f"{time.monotonic() - t0:.0f}s, tokens={usage[run]}, ${_cost(usage[run], model):.4f}")

    # Cosine candidate-vs-oracle over flatten_transcription, voyage-3-large.
    embedder = make_embedding_provider()
    from clear_pipeline.defs.evals.scoring import _cosine  # noqa: E402
    sims = []
    pairs = [(a, b) for a, b in zip(flat[OLD], flat[NEW], strict=True) if a and b]
    if embedder is not None and pairs:
        va = embedder.embed([a for a, _ in pairs], input_type="document")
        vb = embedder.embed([b for _, b in pairs], input_type="document")
        sims = [_cosine(x.embedding, y.embedding) for x, y in zip(va, vb, strict=True)]
    mean = sum(sims) / len(sims) if sims else float("nan")
    print(f"\n  OVERALL  mean cosine similarity ({NEW} vs {OLD}) = {mean:.4f}  "
          f"over {len(sims)} figures (voyage-3-large)")
    co, cn = _cost(usage[OLD], MODEL[OLD]), _cost(usage[NEW], MODEL[NEW])
    print(f"  COST per run:  {_label(OLD)} ${co:.4f}   |   {_label(NEW)} ${cn:.4f}   ({co / max(cn, 1e-9):.1f}x)")
    for run in (OLD, NEW):
        print(f"  {'⚠' if truncs[run] else '✓'} truncations on {_label(run)}: {truncs[run]}")


def main() -> None:
    args = set(sys.argv[1:])
    smoke = "--smoke" in args
    do_dp = "--vision" not in args
    do_vi = "--datapoints" not in args

    reports = _runner.build_corpus()
    if not reports:
        print("No reports found in evals/reports/ — abort.")
        sys.exit(1)
    cap = int(os.environ.get("EVAL_MAX_REPORTS", "0"))
    if smoke:
        reports = reports[:1]
        print(f"SMOKE: 1 report ({reports[0].report_id}), full old-vs-new sweep")
    elif cap:
        reports = reports[:cap]
    print(f"Corpus: {len(reports)} reports — {[r.report_id for r in reports]}")

    if do_dp:
        run_datapoints_eval(reports)
    if do_vi:
        run_vision_eval(reports)


if __name__ == "__main__":
    main()
