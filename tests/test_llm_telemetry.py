import json
import logging
from types import SimpleNamespace

import pytest

from clear_pipeline import llm_telemetry as t
from clear_pipeline.providers import llm


def _entry(message, *, is_dagster_event=False):
    return SimpleNamespace(
        dagster_event=object() if is_dagster_event else None,
        user_message=message,
    )


def test_usd_for_prices_a_known_oss_model():
    usage = {"input_tokens": 1_000_000, "output_tokens": 1_000_000}
    assert t.usd_for("qwen/qwen3-235b-a22b-2507", usage) == 0.09 + 0.55


def test_usd_for_applies_the_haiku_long_prompt_tier():
    low = t.usd_for("claude-haiku-5-5", {"input_tokens": 100_000, "output_tokens": 0})
    high = t.usd_for("claude-haiku-5-5", {"input_tokens": 100_001, "output_tokens": 0})
    assert high > low * 4.9


def test_usd_for_unknown_model_is_zero(caplog):
    with caplog.at_level(logging.WARNING, logger=t.logger.name):
        assert t.usd_for("mystery/model", {"input_tokens": 9, "output_tokens": 9}) == 0.0
    assert any("no price for model" in r.getMessage() for r in caplog.records)


def test_record_llm_call_emits_a_parseable_marked_line(caplog):
    with caplog.at_level(logging.INFO, logger=t.logger.name):
        t.record_llm_call(
            role="datapoints",
            model_requested="claude-haiku-5-5",
            model_served="claude-haiku-5-5",
            fallback_used=False,
            usage={"input_tokens": 1000, "output_tokens": 100, "cache_read_tokens": 50},
            cost_usd=0.00015,
        )
    marked = [r.getMessage() for r in caplog.records if t.CALL_MARKER in r.getMessage()]
    assert len(marked) == 1
    payload = json.loads(marked[0].split(t.CALL_MARKER, 1)[1])
    assert payload["role"] == "datapoints"
    assert payload["cache_read_tokens"] == 50
    assert payload["cost_usd"] == 0.00015


def test_call_messages_keeps_only_log_entries_carrying_the_marker():
    entries = [
        _entry(t.CALL_MARKER + "{}"),
        _entry("an ordinary log line"),
        _entry(t.CALL_MARKER + "{}", is_dagster_event=True),
        _entry(None),
    ]
    assert t.call_messages(entries) == [t.CALL_MARKER + "{}"]


def test_aggregate_calls_sums_per_role_model_and_fallback():
    def msg(role, model, fallback, i, o, c, cost):
        return t.CALL_MARKER + json.dumps({
            "role": role, "model_served": model, "fallback": fallback,
            "input_tokens": i, "output_tokens": o, "cache_read_tokens": c, "cost_usd": cost,
        })

    rows = t.aggregate_calls([
        msg("context", "m", False, 10, 2, 4, 0.001),
        msg("context", "m", False, 5, 1, 0, 0.0005),
        msg("context", "m", True, 3, 1, 0, 0.002),
        msg("datapoints", "big", False, 100, 50, 0, 0.5),
    ])
    by_key = {(r.role, r.model, r.fallback): r for r in rows}
    primary = by_key[("context", "m", False)]
    assert primary.calls == 2
    assert primary.input_tokens == 15
    assert primary.cache_read_tokens == 4
    assert abs(primary.cost_usd - 0.0015) < 1e-9
    assert by_key[("context", "m", True)].calls == 1
    assert by_key[("datapoints", "big", False)].output_tokens == 50


def test_aggregate_calls_ignores_an_unparseable_line():
    assert t.aggregate_calls([t.CALL_MARKER + "not json", "noise"]) == []


class _FakeInner:
    def __init__(self, model, primary_model=None, per_call=None):
        self.role = "context"
        self.model = model
        self.provider_name = "x"
        self._per_call = per_call or {"input_tokens": 1, "output_tokens": 1, "cache_read_tokens": 0}
        self.last_usage = dict(self._per_call)
        self.total_usage = {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0}
        self.last_stop_reason = None
        if primary_model is not None:
            self.primary_model = primary_model

    def _spend(self):
        for k, v in self._per_call.items():
            self.total_usage[k] += v

    def complete_structured(self, **kwargs):
        self._spend()
        return "structured"

    def complete_text(self, **kwargs):
        self._spend()
        return "text"


def test_telemetry_wrapper_records_a_structured_call(monkeypatch):
    seen = []
    monkeypatch.setattr(llm, "record_llm_call", lambda **kw: seen.append(kw))
    wrapped = llm._TelemetryProvider(_FakeInner("served-model"))
    assert wrapped.complete_structured(system="s", user="u") == "structured"
    assert seen[0]["role"] == "context"
    assert seen[0]["model_served"] == "served-model"
    assert seen[0]["fallback_used"] is False
    assert seen[0]["usage"]["input_tokens"] == 1


def test_telemetry_wrapper_flags_a_served_fallback(monkeypatch):
    seen = []
    monkeypatch.setattr(llm, "record_llm_call", lambda **kw: seen.append(kw))
    wrapped = llm._TelemetryProvider(_FakeInner("served-fallback", primary_model="requested-primary"))
    assert wrapped.complete_text(system="s", user="u") == "text"
    assert seen[0]["model_requested"] == "requested-primary"
    assert seen[0]["model_served"] == "served-fallback"
    assert seen[0]["fallback_used"] is True


def test_telemetry_wrapper_delegates_provider_attributes():
    wrapped = llm._TelemetryProvider(_FakeInner("m"))
    assert wrapped.model == "m"
    assert wrapped.role == "context"
    assert wrapped.provider_name == "x"


def test_build_llm_registry_exposes_labeled_values():
    from clear_pipeline.providers import metrics

    rows = [t.LLMAggregateRow(
        role="context", model="m", fallback=False,
        calls=3, input_tokens=30, output_tokens=6, cache_read_tokens=9, cost_usd=0.01,
    )]
    reg = metrics.build_llm_registry("reliefweb_gx", "run-1", rows, finished_at=100.0)
    labels = {"job": "reliefweb_gx", "service": metrics.settings.observability_service_name,
              "run_id": "run-1", "role": "context", "model": "m", "fallback": "false"}
    assert reg.get_sample_value("llm_calls_total", labels) == 3
    assert reg.get_sample_value("llm_cost_usd_total", labels) == 0.01
    assert reg.get_sample_value("llm_cache_read_tokens_total", labels) == 9


def test_push_llm_metrics_is_a_noop_for_an_empty_run(monkeypatch):
    from clear_pipeline.providers import metrics

    called = []
    monkeypatch.setattr(metrics, "_push", lambda *a, **k: called.append(a))
    metrics.push_llm_metrics("reliefweb_gx", "run-1", [])
    assert called == []


def test_charge_adds_the_priced_spend_to_the_budget():
    from clear_pipeline.providers.guardrails import RunBudget

    budget = RunBudget(5.0)
    provider = SimpleNamespace(
        model="claude-haiku-5-5",
        last_usage={"input_tokens": 1000, "output_tokens": 100, "cache_read_tokens": 0},
    )
    usd = t.charge(budget, provider, role="context")
    assert usd == (1000 * 0.10 + 100 * 0.50) / 1_000_000
    assert budget.by_role["context"] == usd
    assert budget.spent == usd


def test_charge_is_a_noop_without_usage():
    from clear_pipeline.providers.guardrails import RunBudget

    budget = RunBudget(5.0)
    assert t.charge(budget, SimpleNamespace(model="claude-haiku-5-5", last_usage=None), role="context") == 0.0
    assert t.charge(budget, None, role="context") == 0.0
    assert budget.spent == 0.0


def test_telemetry_wrapper_records_a_billed_call_that_then_failed(monkeypatch):
    seen = []
    monkeypatch.setattr(llm, "record_llm_call", lambda **kw: seen.append(kw))

    class _Raiser(_FakeInner):
        def complete_structured(self, **kwargs):
            self._spend()
            raise RuntimeError("parse failed after the model billed")

    wrapped = llm._TelemetryProvider(_Raiser("m"))
    with pytest.raises(RuntimeError):
        wrapped.complete_structured(system="s", user="u")
    assert len(seen) == 1
    assert seen[0]["usage"]["input_tokens"] == 1


def test_telemetry_wrapper_skips_a_zero_usage_call(monkeypatch):
    seen = []
    monkeypatch.setattr(llm, "record_llm_call", lambda **kw: seen.append(kw))
    wrapped = llm._TelemetryProvider(_FakeInner("m", per_call={"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0}))
    wrapped.complete_text(system="s", user="u")
    assert seen == []


def test_charging_uses_per_response_cost_not_the_summed_token_tier():
    from clear_pipeline.providers.guardrails import RunBudget

    class _Prov:
        model = "claude-haiku-5-5"

        def __init__(self):
            self.total_cost_usd = 0.0

        def one_call(self):
            self.total_cost_usd += t.usd_for(self.model, {"input_tokens": 60_000, "output_tokens": 0})

    prov = _Prov()
    budget = RunBudget(5.0)
    with t.charging(budget, prov, role="context"):
        prov.one_call()
        prov.one_call()
    base = 2 * (60_000 * 0.10) / 1_000_000
    assert budget.spent == base
    assert budget.spent < (120_000 * 0.50) / 1_000_000
