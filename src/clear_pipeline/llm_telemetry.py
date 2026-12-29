from __future__ import annotations

import json
import logging
from collections.abc import Iterable
from contextlib import contextmanager
from dataclasses import dataclass

logger = logging.getLogger(__name__)

CALL_MARKER = "LLM_CALL "

_USAGE_KEYS = ("input_tokens", "output_tokens", "cache_read_tokens")


_PRICES_PER_1M: dict[str, tuple[float, float]] = {
    "deepseek/deepseek-v3.2": (0.27, 0.40),
    "deepseek/deepseek-v4-flash": (0.14, 0.28),
    "nvidia/nemotron-3.5-lightning": (0.025, 0.10),
    "nvidia/nemotron-3-nano-30b-a3b": (0.05, 0.20),
    "qwen/qwen3-30b-a3b-instruct-2507": (0.05, 0.19),
    "qwen/qwen3-next-80b-a3b-instruct": (0.10, 1.10),
    "qwen/qwen3-235b-a22b-2507": (0.09, 0.55),
    "z-ai/glm-4.6": (0.50, 2.00),
    "z-ai/glm-4.7": (0.40, 1.75),
    "moonshotai/kimi-k2-0905": (0.60, 2.50),
    "claude-haiku-4-5": (1.00, 5.00),
    "claude-haiku-5-5": (0.10, 0.50),
    "claude-sonnet-4-6": (3.00, 15.00),
    "claude-sonnet-5-5": (3.00, 15.00),
}


_LONG_PROMPT_PRICES: dict[str, tuple[int, float, float]] = {
    "claude-haiku-5-5": (100_000, 0.50, 2.50),
}


def usd_for(model: str, usage: dict | None) -> float:
    if not usage:
        return 0.0
    price = _PRICES_PER_1M.get(model)
    if price is None:
        logger.warning(
            "[llm telemetry] no price for model %r — counting $0 (cost under-counts)",
            model,
        )
        return 0.0
    in_price, out_price = price
    in_tok = int(usage.get("input_tokens", 0) or 0)
    out_tok = int(usage.get("output_tokens", 0) or 0)
    tier = _LONG_PROMPT_PRICES.get(model)
    if tier is not None and in_tok > tier[0]:
        _, in_price, out_price = tier
    return (in_tok * in_price + out_tok * out_price) / 1_000_000.0


def charge(budget, provider, *, role: str) -> float:
    usd = usd_for(getattr(provider, "model", ""), getattr(provider, "last_usage", None))
    if usd:
        budget.add_spend(role, usd)
    return usd


def usage_snapshot(provider) -> dict:
    total = getattr(provider, "total_usage", None) or {}
    return {k: int(total.get(k, 0) or 0) for k in _USAGE_KEYS}


def usage_delta(before: dict, after: dict) -> dict:
    return {k: max(0, after.get(k, 0) - before.get(k, 0)) for k in _USAGE_KEYS}


def cost_snapshot(provider) -> float:
    return float(getattr(provider, "total_cost_usd", 0.0) or 0.0)


def charge_delta(budget, provider, before_cost: float, *, role: str) -> float:
    usd = max(0.0, cost_snapshot(provider) - before_cost)
    if usd:
        budget.add_spend(role, usd)
    return usd


@contextmanager
def charging(budget, provider, *, role: str):
    active = budget is not None and provider is not None
    before = cost_snapshot(provider) if active else 0.0
    try:
        yield
    finally:
        if active:
            charge_delta(budget, provider, before, role=role)


def record_llm_call(
    *,
    role: str,
    model_requested: str,
    model_served: str,
    fallback_used: bool,
    usage: dict | None,
    cost_usd: float,
) -> None:
    usage = usage or {}
    payload = {
        "role": role,
        "model_requested": model_requested,
        "model_served": model_served,
        "fallback": bool(fallback_used),
        "input_tokens": int(usage.get("input_tokens", 0) or 0),
        "output_tokens": int(usage.get("output_tokens", 0) or 0),
        "cache_read_tokens": int(usage.get("cache_read_tokens", 0) or 0),
        "cost_usd": float(cost_usd),
    }
    logger.info("%s%s", CALL_MARKER, json.dumps(payload, separators=(",", ":")))


@dataclass(frozen=True)
class LLMAggregateRow:
    role: str
    model: str
    fallback: bool
    calls: int
    input_tokens: int
    output_tokens: int
    cache_read_tokens: int
    cost_usd: float


def call_messages(entries: Iterable) -> list[str]:
    out: list[str] = []
    for entry in entries:
        if getattr(entry, "dagster_event", None) is not None:
            continue
        message = getattr(entry, "user_message", None)
        if message and CALL_MARKER in message:
            out.append(message)
    return out


def _decode(message: str) -> dict | None:
    start = message.find(CALL_MARKER)
    if start == -1:
        return None
    try:
        return json.loads(message[start + len(CALL_MARKER):])
    except (ValueError, TypeError):
        return None


def aggregate_calls(messages: Iterable[str]) -> list[LLMAggregateRow]:
    totals: dict[tuple[str, str, bool], dict] = {}
    for message in messages:
        rec = _decode(message)
        if rec is None:
            continue
        key = (
            str(rec.get("role", "")),
            str(rec.get("model_served", "")),
            bool(rec.get("fallback", False)),
        )
        acc = totals.setdefault(
            key,
            {"calls": 0, "input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0, "cost_usd": 0.0},
        )
        acc["calls"] += 1
        acc["input_tokens"] += int(rec.get("input_tokens", 0) or 0)
        acc["output_tokens"] += int(rec.get("output_tokens", 0) or 0)
        acc["cache_read_tokens"] += int(rec.get("cache_read_tokens", 0) or 0)
        acc["cost_usd"] += float(rec.get("cost_usd", 0.0) or 0.0)
    return [
        LLMAggregateRow(
            role=role,
            model=model,
            fallback=fallback,
            calls=acc["calls"],
            input_tokens=acc["input_tokens"],
            output_tokens=acc["output_tokens"],
            cache_read_tokens=acc["cache_read_tokens"],
            cost_usd=acc["cost_usd"],
        )
        for (role, model, fallback), acc in sorted(totals.items())
    ]
