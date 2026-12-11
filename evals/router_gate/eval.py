"""Router-gate precision eval (ticket 2020).

Signals should be occurrence-ONLY — analytical sitreps/appeals/activity-reports/
chronologies must not reach ground workers. This eval exercises the production
Jev router (``providers.router``/``providers.jev`` — the committed, tightened
``_OCCURRENCE_INSTRUCTIONS``) over a labelled set of negatives (should NOT be a
signal) and positives (genuine discrete incidents), and compares:

  - OLD gate: signal = occurrence
  - NEW gate: signal = occurrence AND NOT analysis   (defs/gx_pipeline _reconcile)

reporting precision/recall of each. Investigation tooling — needs
``OPENROUTER_API_KEY`` for Jev; not wired into any Dagster asset.

Run from the repo root:
    .venv/bin/python evals/router_gate/eval.py
"""

from __future__ import annotations

import sys
from pathlib import Path

from dotenv import load_dotenv

REPO = Path(__file__).resolve().parents[2]
load_dotenv(REPO / ".env")
sys.path.insert(0, str(REPO / "src"))

from clear_pipeline.providers import jev  # noqa: E402
from clear_pipeline.signals.config import settings  # noqa: E402

HI = settings.router_assert_threshold

# (id, title, description, event_span, expected_signal)
CASES: list[tuple[str, str, str, tuple[str, str] | None, bool]] = [
    ("NEG workshop", "SRCS communications",
     "On 4-5 October 2025, SRCS and Movement partners held a two-day communications workshop in "
     "Addis Ababa, which informed a draft SRCS Communications Roadmap. Weekly coordination meetings "
     "began in September 2025.", None, False),
    ("NEG timeline", "Sudan situation overview",
     "27 April 2023: CHF 475,000 allocated from IFRC DREF. 1 May 2023: IFRC launches Emergency Appeal. "
     "April 2024: over 8 million displaced. October 2025: 88,892 people fled El Fasher after an 18-month "
     "siege. SRCS has reached 4,958,222 people.", None, False),
    ("NEG returnee-stats", "Returnee update",
     "In November, 78,710 returnees entered Afghanistan, of whom 85% from Iran and 15% from Pakistan. "
     "1.2 million (82%) of returnees were male.", None, False),
    ("NEG health-delivery", "WHO health service delivery",
     "Key milestones in WHO-supported facilities in November: 126,752 people received OPD consultations, "
     "2,581 children received measles vaccination, 8,618 individuals received mental health consultations.",
     None, False),
    ("NEG cumulative-pin", "Sudan humanitarian needs",
     "As of June 2026, an estimated 24.7 million people across Sudan need humanitarian assistance since "
     "the conflict began in April 2023.", None, False),
    ("POS flood", "Kassala floods",
     "Flash floods struck Kassala state on 12 July 2026, killing 14 people and displacing an estimated "
     "3,200 overnight.", ("2026-07-12", "2026-07-12"), True),
    ("POS attack", "El Fasher shelling",
     "RSF shelling of El Fasher on 2 August 2026 killed at least 20 civilians and damaged the main hospital.",
     ("2026-08-02", "2026-08-02"), True),
    ("POS outbreak", "Cholera Gezira",
     "A cholera outbreak was declared in Gezira state on 5 July 2026 after 120 cases were confirmed in "
     "three localities.", ("2026-07-05", "2026-07-05"), True),
    ("POS aidworker", "Kadugli convoy attack",
     "On 24 October 2026 an armed attack on an aid convoy near Kadugli killed three humanitarian workers.",
     ("2026-10-24", "2026-10-24"), True),
]


def main() -> None:
    rows = []
    for cid, title, desc, span, exp in CASES:
        oa = jev.classify_occurrence_analysis(title=title, description=desc, event_span=span)
        occ, ana = oa.occurrence_p >= HI, oa.analysis_p >= HI
        rows.append((cid, oa.occurrence_p, oa.analysis_p, occ, occ and not ana, exp))

    print(f"{'case':22} {'occ_p':>5} {'ana_p':>5} {'OLD':>5} {'NEW':>5}  expected")
    for cid, op, ap, old_s, new_s, exp in rows:
        print(f"{cid:22} {op:5.2f} {ap:5.2f} {str(old_s):>5} {str(new_s):>5}  {'SIGNAL' if exp else 'drop'}")

    def score(idx: int) -> tuple[int, int, int, int, float, float]:
        tp = sum(1 for r in rows if r[idx] and r[5])
        fp = sum(1 for r in rows if r[idx] and not r[5])
        fn = sum(1 for r in rows if not r[idx] and r[5])
        tn = sum(1 for r in rows if not r[idx] and not r[5])
        prec = tp / (tp + fp) if (tp + fp) else float("nan")
        rec = tp / (tp + fn) if (tp + fn) else float("nan")
        return tp, fp, tn, fn, prec, rec

    for name, idx in (("OLD (occurrence)", 3), ("NEW (occ & ~analysis)", 4)):
        tp, fp, tn, fn, prec, rec = score(idx)
        print(f"\n{name}: TP={tp} FP={fp} TN={tn} FN={fn}  precision={prec:.2f} recall={rec:.2f}")

    # The document path (reliefweb segments) is labelled by router.classify_text — the
    # LLM running _ROUTER_SYSTEM, not Jev. Exercise it too so the eval covers the path
    # the fix actually changes. Needs the `signal` provider (LLM_SIGNAL_API_KEY).
    from clear_pipeline.providers.router import classify_text
    print("\n--- document labeler (router.classify_text / _ROUTER_SYSTEM) ---")
    doc = []
    for cid, title, desc, _span, exp in CASES:
        try:
            d = classify_text(f"{title}\n{desc}")
        except Exception as exc:  # noqa: BLE001
            print(f"  classify_text unavailable: {exc}")
            break
        new_s = d.occurrence and not d.analysis
        doc.append((new_s, exp))
        print(f"  {cid:22} occ={d.occurrence!s:5} ana={d.analysis!s:5} -> signal={new_s!s:5}  {'SIGNAL' if exp else 'drop'}")
    if doc:
        tp = sum(1 for s, e in doc if s and e)
        fp = sum(1 for s, e in doc if s and not e)
        fn = sum(1 for s, e in doc if not s and e)
        prec = tp / (tp + fp) if (tp + fp) else float("nan")
        rec = tp / (tp + fn) if (tp + fn) else float("nan")
        print(f"\nNEW gate via classify_text: precision={prec:.2f} recall={rec:.2f}")


if __name__ == "__main__":
    main()
