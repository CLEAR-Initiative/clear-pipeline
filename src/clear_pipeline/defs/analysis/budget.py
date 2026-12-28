"""Per-run cost budget for the analysis module (doc §7, §11).

Wires ``providers/guardrails.RunBudget`` — which exists but is otherwise unwired
— into the analysis module: a thread-safe soft cap on total LLM spend for one
Dagster run. The runtime (:mod:`runtime`) charges the budget after each call and
gates the next dispatch on :meth:`RunBudget.allow_more_spend`.
"""

from __future__ import annotations

import logging
import os

from clear_pipeline.llm_telemetry import usd_for
from clear_pipeline.providers.guardrails import RunBudget

logger = logging.getLogger(__name__)

# Default per-run cap (USD). Dedicated to the analysis module so it is tuned
# independently of the KB ingest cap (KB_MAX_COST_USD_PER_RUN).
_DEFAULT_CAP_USD = 5.0
_CAP_ENV = "ANALYSIS_MAX_COST_USD_PER_RUN"

def analysis_cap_usd() -> float:
    """The configured per-run cap (``ANALYSIS_MAX_COST_USD_PER_RUN``)."""
    return float(os.environ.get(_CAP_ENV, str(_DEFAULT_CAP_USD)))


def analysis_run_budget() -> RunBudget:
    """A fresh :class:`RunBudget` for one analysis run, at the configured cap."""
    return RunBudget(analysis_cap_usd())


def charge(budget: RunBudget, provider, *, role: str = "analysis") -> float:
    """Charge ``budget`` for the provider's most recent call and return the USD.

    Reads ``provider.last_usage`` + ``provider.model`` (so a fallback to a
    different model is priced on what actually served). Call once per completed
    LLM call, with one provider instance per concurrent unit so ``last_usage``
    is unambiguous (doc §7 concurrency caveat).
    """
    usd = usd_for(getattr(provider, "model", ""), getattr(provider, "last_usage", None))
    if usd:
        budget.add_spend(role, usd)
    return usd
