"""Tests for pure helpers in the LLM provider.

The providers themselves are network-bound; these target the
deterministic parsing helpers in isolation.
"""

import json

import pytest

from clear_pipeline.providers.llm import (
    FallbackProvider,
    OpenAICompatibleProvider,
    _strip_code_fence,
    make_llm_provider,
)


class TestDisableThinkingWiring:
    """`disable_thinking` must suppress reasoning on BOTH wire providers: Ollama
    (`think: false`) and OpenRouter (`reasoning.enabled: false`). Sending only
    one leaves a reasoning model emitting reasoning tokens on the other, which
    empties `content` on a short-output role (the enrich/context bug)."""

    def _provider(self, **kw):
        return OpenAICompatibleProvider(
            role="context", model="nvidia/nemotron-3-nano-30b-a3b",
            base_url="https://openrouter.ai/api/v1", api_key="sk-test", **kw,
        )

    def test_disable_thinking_sets_both_provider_switches(self):
        p = self._provider(disable_thinking=True)
        assert p._base_extra_body["think"] is False                   # Ollama
        assert p._base_extra_body["reasoning"] == {"enabled": False}  # OpenRouter

    def test_no_base_body_when_thinking_left_on(self):
        p = self._provider(disable_thinking=False)
        assert p._base_extra_body == {}

    def test_require_parameters_only_on_structured_calls(self):
        # The crux of the translate 404: require_parameters must NOT ride on a
        # complete_text call. With it, OpenRouter ALSO requires support for the
        # reasoning off-switch, and a non-reasoning model's endpoints get filtered
        # out ("Filter by Parameters" -> 404). It belongs only on structured
        # (response_format) calls.
        p = self._provider(disable_thinking=True, require_parameters=True)
        structured = p._request_extra_kwargs(structured=True)["extra_body"]
        text = p._request_extra_kwargs(structured=False)["extra_body"]
        assert structured["provider"] == {"require_parameters": True}
        assert "provider" not in text  # never on the complete_text path
        # the reasoning off-switch rides BOTH paths
        for body in (structured, text):
            assert body["think"] is False
            assert body["reasoning"] == {"enabled": False}

    def test_require_parameters_absent_when_not_requested(self):
        p = self._provider(disable_thinking=False, require_parameters=False)
        assert p._request_extra_kwargs(structured=True) == {}
        assert p._request_extra_kwargs(structured=False) == {}

    def test_no_think_reaches_an_openrouter_fallback(self, monkeypatch):
        # Regression: the enrich error was an empty response from the FALLBACK
        # (nvidia/nemotron-3-nano-30b-a3b). When the fallback is itself a
        # reasoning model, the role's NO_THINK must disable reasoning on it too,
        # not just the primary.
        env = {
            "LLM_CONTEXT_PROVIDER": "openai_compat",
            "LLM_CONTEXT_MODEL": "nvidia/nemotron-3-ultra-550b-a55b:free",
            "LLM_CONTEXT_API_KEY": "sk-primary",
            "LLM_CONTEXT_BASE_URL": "https://openrouter.ai/api/v1",
            "LLM_CONTEXT_NO_THINK": "true",
            "LLM_CONTEXT_FALLBACK_PROVIDER": "openai_compat",
            "LLM_CONTEXT_FALLBACK_MODEL": "nvidia/nemotron-3-nano-30b-a3b",
            "LLM_CONTEXT_FALLBACK_API_KEY": "sk-fallback",
            "LLM_CONTEXT_FALLBACK_BASE_URL": "https://openrouter.ai/api/v1",
        }
        for k, v in env.items():
            monkeypatch.setenv(k, v)

        provider = make_llm_provider("context")._inner
        assert isinstance(provider, FallbackProvider)
        for p in (provider._primary, provider._fallback):
            assert p._base_extra_body["reasoning"] == {"enabled": False}
            assert p._base_extra_body["think"] is False

    def test_require_parameters_reaches_an_openrouter_fallback(self, monkeypatch):
        # The extraction fallback is a cheap OpenRouter structured model (not
        # Claude), so the role's REQUIRE_PARAMETERS must force it — like the
        # primary — onto a backend that enforces response_format; otherwise a
        # fallback call can land on a response_format-only endpoint and corrupt
        # the JSON. (Translation inherits this role.)
        env = {
            "LLM_EXTRACTION_PROVIDER": "openai_compat",
            "LLM_EXTRACTION_MODEL": "qwen/qwen3-235b-a22b-2507",
            "LLM_EXTRACTION_API_KEY": "sk-primary",
            "LLM_EXTRACTION_BASE_URL": "https://openrouter.ai/api/v1",
            "LLM_EXTRACTION_REQUIRE_PARAMETERS": "true",
            "LLM_EXTRACTION_FALLBACK_PROVIDER": "openai_compat",
            "LLM_EXTRACTION_FALLBACK_MODEL": "deepseek/deepseek-v4-flash",
            "LLM_EXTRACTION_FALLBACK_API_KEY": "sk-fallback",
            "LLM_EXTRACTION_FALLBACK_BASE_URL": "https://openrouter.ai/api/v1",
        }
        for k, v in env.items():
            monkeypatch.setenv(k, v)

        provider = make_llm_provider("extraction")._inner
        assert isinstance(provider, FallbackProvider)
        for p in (provider._primary, provider._fallback):
            assert p._request_extra_kwargs(structured=True)["extra_body"]["provider"] == {
                "require_parameters": True
            }
            # ...but never on a complete_text call (the translate path).
            assert "provider" not in p._request_extra_kwargs(structured=False).get("extra_body", {})

class TestStripCodeFence:
    """Some OpenRouter-hosted models (observed: google/gemma-4-26b-a4b)
    wrap valid JSON in a markdown ```json fence despite response_format=
    json_schema, which fails model_validate_json on the backticks. The
    stripper unwraps it so the good content parses; it must no-op on
    well-behaved (unfenced) output."""

    @pytest.mark.parametrize(
        "raw,expected",
        [
            # The exact gemma-4 shape from the eval logs.
            ('```json\n{"context":"across the country."}\n```',
             '{"context":"across the country."}'),
            # Fence with no language tag.
            ('```\n{"a":1}\n```', '{"a":1}'),
            # Single-line fence with an inline language tag.
            ('```json {"inline":1} ```', '{"inline":1}'),
            # Leading/trailing whitespace around the whole fenced block.
            ('  ```json\n{"pad":2}\n```  ', '{"pad":2}'),
        ],
    )
    def test_unwraps_fenced_json(self, raw, expected):
        out = _strip_code_fence(raw)
        assert out == expected
        assert json.loads(out) == json.loads(expected)  # parses cleanly

    def test_noop_on_unfenced_json(self):
        clean = '{"clean":true,"n":3}'
        assert _strip_code_fence(clean) == clean

    def test_noop_on_plain_text(self):
        # A non-JSON, non-fenced string is returned unchanged (the caller's
        # model_validate_json will raise the real error, not the stripper).
        assert _strip_code_fence("not json at all") == "not json at all"

    def test_handles_empty(self):
        assert _strip_code_fence("") == ""


# ── FallbackProvider + circuit breaker ────────────────────────────────

from clear_pipeline.providers.llm import EmptyResponseError


class _FakeProvider:
    """Minimal LLMProvider double. The first `fail_times` calls raise a provider
    error (EmptyResponseError ∈ _FALLBACK_ERRORS), then it succeeds. `raises`
    overrides the exception type (e.g. TypeError for a programming error)."""

    def __init__(self, name, *, fail_times=0, tag="ok", raises=EmptyResponseError,
                 provider=None, account=None, exc=None):
        self.role = "context"
        self.model = name
        self.provider_name = provider or name
        self._exc = exc
        if account is not None:
            self.account_id = account
        self._fail_times = fail_times
        self._tag = tag
        self._raises = raises
        self.calls = 0

    def complete_text(self, **kw):
        self.calls += 1
        if self.calls <= self._fail_times:
            if self._exc is not None:
                raise self._exc
            raise self._raises(f"{self.model} boom {self.calls}")
        return self._tag

    complete_structured = complete_text


class TestFallbackProvider:
    def test_uses_primary_when_it_works(self):
        p, f = _FakeProvider("p", tag="P"), _FakeProvider("f", tag="F")
        fb = FallbackProvider(p, f)
        assert fb.complete_text(system="", user="") == "P"
        assert f.calls == 0  # fallback untouched

    def test_falls_back_on_primary_failure(self):
        p = _FakeProvider("p", fail_times=1)      # fails once
        f = _FakeProvider("f", tag="F")
        fb = FallbackProvider(p, f)
        assert fb.complete_text(system="", user="") == "F"  # served by fallback
        assert f.calls == 1

    def test_circuit_opens_after_consecutive_failures(self):
        # Primary always fails. After open_after=2, the breaker trips and the
        # primary is no longer even called — every request goes to fallback.
        p = _FakeProvider("p", fail_times=999)
        f = _FakeProvider("f", tag="F")
        fb = FallbackProvider(p, f, open_after=2, cooldown_seconds=300)
        for _ in range(5):
            assert fb.complete_text(system="", user="") == "F"
        # Primary tried only up to the trip point (2), then skipped entirely.
        assert p.calls == 2
        assert f.calls == 5

    def test_recovery_resets_failure_count(self):
        # 1 failure then successes — breaker never trips (needs 2 consecutive).
        p = _FakeProvider("p", fail_times=1, tag="P")
        f = _FakeProvider("f", tag="F")
        fb = FallbackProvider(p, f, open_after=2)
        assert fb.complete_text(system="", user="") == "F"  # 1st fails → fallback
        assert fb.complete_text(system="", user="") == "P"  # recovers
        assert fb.complete_text(system="", user="") == "P"  # stays on primary

    def test_programming_error_propagates_not_falls_back(self):
        # A TypeError from our own code is NOT a provider failure — it must
        # propagate, not silently trip the breaker and double spend on Claude.
        p = _FakeProvider("p", fail_times=1, raises=TypeError)
        f = _FakeProvider("f", tag="F")
        fb = FallbackProvider(p, f)
        with pytest.raises(TypeError):
            fb.complete_text(system="", user="")
        assert f.calls == 0  # fallback never reached

    def test_model_reports_the_serving_provider(self):
        # `llm.model` is persisted as provenance AFTER the call, so it must name
        # who actually served it — primary when healthy, fallback once it fails.
        p = _FakeProvider("cheap", fail_times=1, tag="P")
        f = _FakeProvider("claude", tag="F")
        fb = FallbackProvider(p, f, open_after=2)
        assert fb.model == "cheap"                 # before any call, defaults to primary
        fb.complete_text(system="", user="")       # primary fails → fallback serves
        assert fb.model == "claude"                # provenance = the model that produced it
        fb.complete_text(system="", user="")       # primary recovers
        assert fb.model == "cheap"


from types import SimpleNamespace
from unittest.mock import MagicMock

from pydantic import BaseModel

from clear_pipeline.providers.llm import AnthropicProvider, TruncatedResponseError, _pydantic_to_anthropic_tool


class _AllDefaults(BaseModel):
    items: list[str] = []


class TestTruncatedStructuredReply:
    def test_anthropic_raises_when_the_tool_call_is_cut_off(self):
        # `{}` validates against an all-defaults schema, so without the check a
        # cut-off reply would read as "nothing found".
        p = AnthropicProvider(role="extraction", model="claude-sonnet-5-5", api_key="k")
        p._client = MagicMock()
        p._client.messages.create.return_value = SimpleNamespace(
            content=[SimpleNamespace(type="tool_use", name=_pydantic_to_anthropic_tool(_AllDefaults)["name"], input={})],
            usage=SimpleNamespace(input_tokens=100, output_tokens=4096),
            stop_reason="max_tokens",
        )
        with pytest.raises(TruncatedResponseError, match="max_tokens=4096"):
            p.complete_structured(system="s", user="u", schema=_AllDefaults, max_tokens=4096)
        assert p.last_stop_reason == "length"

    def test_truncation_falls_back(self):
        p = _FakeProvider("p", fail_times=1, raises=TruncatedResponseError)
        f = _FakeProvider("f", tag="F")
        assert FallbackProvider(p, f).complete_structured(system="", user="") == "F"


class TestHaikuEffort:
    """Haiku 5.5 thinks by default at `medium` effort, and thinking cannot be
    disabled above `high` — so effort is the only lever on its reasoning spend.
    Every other model must be left alone, which is why the sentinel matters:
    `output_config=None` would be sent as a null rather than omitted.
    """

    def _provider(self, model: str):
        import anthropic

        p = AnthropicProvider(role="context", model=model, api_key="k")
        p._client = MagicMock()
        p._client.messages.create.return_value = SimpleNamespace(
            content=[SimpleNamespace(type="text", text="hello")],
            usage=SimpleNamespace(input_tokens=10, output_tokens=2),
            stop_reason="end_turn",
        )
        p.complete_text(system="s", user="u")
        return p._client.messages.create.call_args.kwargs, anthropic

    def test_haiku_5_5_asks_for_low_effort(self):
        kwargs, _ = self._provider("claude-haiku-5-5")
        assert kwargs["output_config"] == {"effort": "low"}

    def test_every_other_model_omits_output_config(self):
        kwargs, anthropic = self._provider("claude-sonnet-5-5")
        # The SDK's omit sentinel, not None: a null would be sent on the wire.
        assert kwargs["output_config"] is anthropic.omit


import anthropic
import httpx

from clear_pipeline.providers.llm import (
    LLMUnavailableError,
    is_account_refusal,
    is_llm_unavailable,
)

_CREDIT_400 = "Your credit balance is too low to access the Anthropic API."
_LONG_PROMPT_400 = "prompt is too long: 300000 tokens > 200000 maximum"


def _anthropic_400(message):
    return anthropic.BadRequestError(
        message,
        response=httpx.Response(
            400, request=httpx.Request("POST", "https://api.anthropic.com/v1/messages"),
        ),
        body=None,
    )


def _account_provider(model, *, provider, account, **kw):
    return _FakeProvider(model, provider=provider, account=account, **kw)


class TestAccountRefusal:
    def test_exhausted_credits_is_a_refusal_but_a_long_prompt_is_not(self):
        assert is_account_refusal(_anthropic_400(_CREDIT_400))
        assert is_llm_unavailable(_anthropic_400(_CREDIT_400))
        assert not is_account_refusal(_anthropic_400(_LONG_PROMPT_400))

    def test_a_rate_limit_is_not_a_refusal(self):
        rate_limited = anthropic.RateLimitError(
            "rate limited",
            response=httpx.Response(
                429, request=httpx.Request("POST", "https://api.anthropic.com/v1/messages"),
            ),
            body=None,
        )
        assert is_llm_unavailable(rate_limited)
        assert not is_account_refusal(rate_limited)

    def test_no_fallback_when_it_bills_the_same_account(self):
        p = _account_provider("haiku", provider="anthropic", account="acct",
                              fail_times=1, exc=_anthropic_400(_CREDIT_400))
        f = _account_provider("opus", provider="anthropic", account="acct", tag="F")
        fb = FallbackProvider(p, f)
        with pytest.raises(LLMUnavailableError):
            fb.complete_text(system="", user="")
        assert f.calls == 0

    def test_fallback_still_tried_when_it_bills_another_account(self):
        p = _account_provider("haiku", provider="anthropic", account="anthropic-acct",
                              fail_times=1, exc=_anthropic_400(_CREDIT_400))
        f = _account_provider("deepseek", provider="openai_compat",
                              account="openrouter-acct", tag="F")
        fb = FallbackProvider(p, f)
        assert fb.complete_text(system="", user="") == "F"
        assert f.calls == 1

    def test_a_long_prompt_still_reaches_the_same_account_fallback(self):
        p = _account_provider("haiku", provider="anthropic", account="acct",
                              fail_times=1, exc=_anthropic_400(_LONG_PROMPT_400))
        f = _account_provider("opus", provider="anthropic", account="acct", tag="F")
        fb = FallbackProvider(p, f)
        assert fb.complete_text(system="", user="") == "F"
        assert f.calls == 1

    def test_the_wrapper_is_itself_unavailable(self):
        assert is_llm_unavailable(LLMUnavailableError("haiku: credit balance is too low"))

    def test_a_bad_reply_is_not_unavailable(self):
        from clear_pipeline.providers.llm import (
            TruncatedResponseError,
            UnusableResponseError,
        )
        assert not is_llm_unavailable(EmptyResponseError("empty"))
        assert not is_llm_unavailable(UnusableResponseError("no json"))
        assert not is_llm_unavailable(TruncatedResponseError("cut off"))

    def test_refusal_leaves_the_breaker_closed(self):
        p = _account_provider("haiku", provider="anthropic", account="acct", tag="P",
                              fail_times=2, exc=_anthropic_400(_CREDIT_400))
        f = _account_provider("opus", provider="anthropic", account="acct", tag="F")
        fb = FallbackProvider(p, f, open_after=2)
        for _ in range(2):
            with pytest.raises(LLMUnavailableError):
                fb.complete_text(system="", user="")
        assert fb.complete_text(system="", user="") == "P"
        assert f.calls == 0


from pydantic import BaseModel, ValidationError

from clear_pipeline.providers.llm import (
    _retry_structured_call,
    _unwrap_parameter_blocks,
    _validate_with_parameter_repair,
)


class _Sector(BaseModel):
    top_needs: list[str]
    note: str = ""


_HYBRID = '\n<parameter name="0">Water trucking halted. [R1]</parameter>\n<parameter name="1">Kalma camp below standard. [R5]</parameter>\n'


class TestParameterBlockRepair:
    def test_a_block_string_becomes_a_list(self):
        assert _unwrap_parameter_blocks(_HYBRID) == [
            "Water trucking halted. [R1]",
            "Kalma camp below standard. [R5]",
        ]

    def test_prose_mentioning_the_tag_is_left_alone(self):
        prose = 'The model emitted <parameter name="0">x</parameter> and then explained why.'
        assert _unwrap_parameter_blocks(prose) == prose

    def test_an_unclosed_block_is_left_alone(self):
        truncated = '\n<parameter name="0">Water trucking halted'
        assert _unwrap_parameter_blocks(truncated) == truncated

    def test_it_recurses_into_nested_payloads(self):
        payload = {"a": {"b": _HYBRID}, "c": [_HYBRID]}
        out = _unwrap_parameter_blocks(payload)
        assert out["a"]["b"] == ["Water trucking halted. [R1]", "Kalma camp below standard. [R5]"]
        assert out["c"][0] == ["Water trucking halted. [R1]", "Kalma camp below standard. [R5]"]

    def test_a_hybrid_tool_call_validates_after_repair(self):
        out = _validate_with_parameter_repair(_Sector, {"top_needs": _HYBRID, "note": "ok"})
        assert out.top_needs == ["Water trucking halted. [R1]", "Kalma camp below standard. [R5]"]
        assert out.note == "ok"

    def test_a_healthy_payload_is_untouched(self):
        out = _validate_with_parameter_repair(_Sector, {"top_needs": ["a", "b"]})
        assert out.top_needs == ["a", "b"]

    def test_an_unrepairable_payload_reraises(self):
        with pytest.raises(ValidationError):
            _validate_with_parameter_repair(_Sector, {"top_needs": 42})

    def test_a_validation_error_is_resampled(self):
        try:
            _Sector.model_validate({"top_needs": 42})
        except ValidationError as exc:
            assert _retry_structured_call(exc)


from types import SimpleNamespace as _NS

from clear_pipeline.providers.llm import _carry_retry_usage, run_structured_ladder


class _UsageProvider:
    def __init__(self):
        self.model = "m"
        self.last_usage = None
        self.retry_usage = None


class TestRetryUsageIsBilled:
    def test_carry_accumulates_each_failed_attempt(self):
        provider = _UsageProvider()
        provider.last_usage = {"input_tokens": 7, "output_tokens": 3}
        _carry_retry_usage(_NS(args=(provider,)))
        assert provider.retry_usage == {"input_tokens": 7, "output_tokens": 3}
        provider.last_usage = {"input_tokens": 1, "output_tokens": 1}
        _carry_retry_usage(_NS(args=(provider,)))
        assert provider.retry_usage == {"input_tokens": 8, "output_tokens": 4, "cache_read_tokens": 0}

    def test_carry_tolerates_a_stateless_retry_state(self):
        _carry_retry_usage(_NS(args=()))

    def test_the_ladder_bills_a_failed_retry_too(self):
        provider = _UsageProvider()

        def attempt(cap, timeout):
            provider.retry_usage = {"input_tokens": 10, "output_tokens": 5}
            provider.last_usage = {"input_tokens": 100, "output_tokens": 50}
            return "ok"

        assert run_structured_ladder(
            provider, attempt, max_tokens=1000, base_seconds=1.0,
        ) == "ok"
        assert provider.last_usage == {"input_tokens": 110, "output_tokens": 55, "cache_read_tokens": 0}

    def test_a_failed_repair_does_not_claim_success(self, caplog):
        with caplog.at_level("WARNING"), pytest.raises(ValidationError):
            _validate_with_parameter_repair(_Sector, {"top_needs": _HYBRID, "note": {"a": 1}})
        assert "repaired" not in caplog.text
