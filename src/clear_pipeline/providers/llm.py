"""LLM provider abstraction — Anthropic (v1) + OpenAI-compatible (v2 OSS).

Every LLM call in the knowledge-base pipeline goes through
``make_llm_provider(role)`` so the choice of provider and model is
driven entirely by env vars. Four roles today, split so each task runs
on a model matched to its stakes (cheap/tolerant → Haiku, accuracy- or
quality-critical → Sonnet), all still tfvars-tunable:

  - ``context``    — cheap, per-chunk contextualization. Uses prompt
                     caching heavily. Haiku.
  - ``extraction`` — per-chunk structured tagging (locations / time range /
                     event types / need sectors). Highest volume, tolerant
                     (has a validation-repair retry) → Haiku.
  - ``datapoints`` — the 6-domain numeric figure extraction. Accuracy-
                     critical (wrong numbers = wrong humanitarian data) →
                     Sonnet.
  - ``narrative``  — situation-analysis prose + sector generation. Low
                     volume, high quality bar → Sonnet.

``datapoints`` and ``narrative`` fall back to the ``extraction`` role's
env when their own vars aren't set, so a code deploy that lands before
the infra apply adding the per-role vars keeps working — and stays on
whatever ``extraction`` pointed at (Sonnet, pre-split) until that apply.

Both implementations expose ``complete_structured`` returning an
instance of the caller's Pydantic schema. Downstream code never
branches on which provider answered — the schema round-trips give us
identical typing regardless of source.

Cache semantics:
  - AnthropicProvider uses ``cache_control`` on the system prompt when
    ``cache_key`` is provided. Callers set ``cache_key`` to something
    stable across many requests (typically the doc id) so Anthropic
    reuses the KV cache for the doc-level context on chunks 2..N.
  - OpenAICompatibleProvider ignores ``cache_key`` — most OSS-hosted
    providers don't yet expose a caching API. When Together / Fireworks
    stabilise their caching interfaces this class flips the same
    parameter on the request; call sites need no change.

Retry semantics:
  - Both providers wrap the outbound call in ``tenacity`` with
    exponential backoff on RateLimit / connection errors. Structured-
    output parse failures retry the LLM call once with the previous
    (raw) output appended to the user prompt as feedback — that
    boosts JSON compliance materially on Llama models without any
    guided-grammar plumbing.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import re
import threading
import time
from collections.abc import Callable
from typing import Any, Literal, Protocol, TypeVar, cast

import anthropic
from anthropic.types import ToolChoiceParam
import openai
from pydantic import BaseModel, ValidationError
from tenacity import (
    retry,
    retry_if_exception,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from clear_pipeline.llm_telemetry import cost_snapshot, record_llm_call, usage_delta, usage_snapshot, usd_for

logger = logging.getLogger(__name__)

LLMRole = Literal["context", "extraction", "datapoints", "narrative", "signal", "translate", "vision", "analysis", "analysis_judge"]

# Per-request timeout (seconds). A flaky/hung model must fail FAST so it can be
# retried or fall back — never block the pipeline. 600s (the old value) let a
# single hung endpoint stall for 10 min × retries. 90s is ample for these
# completions (≤1500 output tokens) while turning a hang into a quick failure.
# Tune with LLM_TIMEOUT_SECONDS.
DEFAULT_TIMEOUT_SECONDS = float(os.environ.get("LLM_TIMEOUT_SECONDS", "90"))

MIN_OUTPUT_TOKENS_PER_SECOND = 25.0

MAX_STRUCTURED_TIMEOUT_SECONDS = 600.0

STRUCTURED_LADDER: tuple[tuple[int, int], ...] = ((1, 1), (2, 2), (3, 4))


def structured_attempts(max_tokens: int, base_seconds: float) -> list[tuple[int, float]]:
    first = max(base_seconds, max_tokens / MIN_OUTPUT_TOKENS_PER_SECOND)
    return [
        (max_tokens * cap, max(base_seconds, min(MAX_STRUCTURED_TIMEOUT_SECONDS, first * wait)))
        for cap, wait in STRUCTURED_LADDER
    ]


#: Normalised ``last_stop_reason`` for "the reply hit max_tokens and is cut
#: off" — OpenAI-compatible ``finish_reason == "length"`` and Anthropic
#: ``stop_reason == "max_tokens"`` both map to it.
STOP_LENGTH = "length"

DEFAULT_MAX_TOKENS = 1024


def _normalise_stop_reason(reason: Any) -> str | None:
    if not isinstance(reason, str) or not reason:
        return None
    return STOP_LENGTH if reason in ("length", "max_tokens") else reason


def extract_json_object(text: str) -> str | None:
    """Return the first top-level ``{...}`` object in ``text`` (brace-matched,
    respecting string literals/escapes), or None. Lets us recover the JSON when a
    model wraps it in prose or emits a reasoning preamble."""
    start = text.find("{")
    if start == -1:
        return None
    depth = 0
    in_str = False
    escape = False
    for i in range(start, len(text)):
        c = text[i]
        if in_str:
            if escape:
                escape = False
            elif c == "\\":
                escape = True
            elif c == '"':
                in_str = False
        elif c == '"':
            in_str = True
        elif c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return text[start : i + 1]
    return None


def parse_json_object(text: str) -> dict[str, Any] | None:
    """Parse a model's JSON body. Tolerates a ```json code fence and — for
    models that wrap the JSON in prose or a reasoning preamble — falls back to
    the first balanced ``{...}`` object found anywhere in the text.

    Lives here rather than in the caller so ``complete_text(expects_json=True)``
    can apply exactly the same test the caller would, and raise instead of
    handing back a body the caller can only reject (clear C-1635).
    """
    s = text.strip()
    if s.startswith("```"):
        s = s[3:]
        if s[:4].lower() == "json":
            s = s[4:]
        if s.endswith("```"):
            s = s[:-3]
        s = s.strip()
    # Try the whole (fence-stripped) body first, then the extracted object.
    for candidate in (s, extract_json_object(s)):
        if not candidate:
            continue
        try:
            parsed = json.loads(candidate)
        except (json.JSONDecodeError, ValueError):
            continue
        if isinstance(parsed, dict):
            return parsed
    return None


class EmptyResponseError(RuntimeError):
    """A provider returned an empty/whitespace body (or no choices). Treated as
    a failure — not a successful empty string — so a configured fallback
    re-serves the call and the breaker counts it, rather than the context step
    silently embedding a blank prefix and poisoning that chunk."""


class UnusableResponseError(RuntimeError):
    """A provider asked for JSON returned a body that holds none.

    A reply can be non-empty and still worthless: prod saw four output tokens
    and a natural stop where a translation should have been (clear C-1635). An
    empty body already raises `EmptyResponseError` so the fallback re-serves
    the call; this is the same failure wearing a different disguise, and it has
    to raise for the same reason — returned as a success it bypasses the
    fallback and the breaker entirely, and the caller's own parse can only
    report it after the fact.
    """


class TruncatedResponseError(RuntimeError):
    """A structured reply hit max_tokens before its tool call was complete."""


_TIMEOUT_ERRORS: tuple[type[BaseException], ...] = (anthropic.APITimeoutError, openai.APITimeoutError)

_STRUCTURED_RETRY_ERRORS: tuple[type[BaseException], ...] = (
    ValidationError,
    anthropic.RateLimitError,
    anthropic.APIConnectionError,
    anthropic.InternalServerError,
    openai.RateLimitError,
    openai.APIConnectionError,
    openai.InternalServerError,
)


def _retry_structured_call(exc: BaseException) -> bool:
    return isinstance(exc, _STRUCTURED_RETRY_ERRORS) and not isinstance(exc, _TIMEOUT_ERRORS)


def _carry_retry_usage(retry_state: Any) -> None:
    provider = retry_state.args[0] if getattr(retry_state, "args", None) else None
    if provider is None:
        return
    provider.retry_usage = _add_usage(
        getattr(provider, "retry_usage", None), getattr(provider, "last_usage", None),
    )


def run_structured_ladder(
    provider: Any,
    attempt: Callable[[int, float], TModel],
    *,
    max_tokens: int,
    base_seconds: float,
) -> TModel:
    steps = structured_attempts(max_tokens, base_seconds)
    spent: dict[str, int] | None = None
    tried: list[int] = []
    try:
        for cap, timeout in steps:
            tried.append(cap)
            provider.last_usage = None
            provider.retry_usage = None
            try:
                return attempt(cap, timeout)
            except TruncatedResponseError:
                if len(tried) == len(steps):
                    raise TruncatedResponseError(
                        f"{provider.model} stopped at max_tokens={cap} before finishing the structured reply "
                        f"(tried max_tokens={', '.join(str(c) for c in tried)})",
                    ) from None
                logger.warning(
                    "[LLM] %s cut off at max_tokens=%d, retrying at max_tokens=%d",
                    provider.model, cap, steps[len(tried)][0],
                )
            finally:
                spent = _add_usage(
                    spent, _add_usage(provider.last_usage, getattr(provider, "retry_usage", None)),
                )
        raise TruncatedResponseError(f"{provider.model} has no structured attempt to make")
    finally:
        provider.last_usage = spent


def _require_json(text: str, model: str, expects_json: bool, stop_reason: str | None) -> None:
    """Raise `UnusableResponseError` when a caller asked for JSON and `text`
    holds none. Runs AFTER the empty check, so an empty body still reads as
    `EmptyResponseError` and nothing about that path changes.

    A reply CUT OFF at `max_tokens` is exempt. It is unparseable *because* it
    was truncated, which is a different problem with its own recovery in the
    caller — split the call, or raise the cap (clear C-1609) — and the fallback
    could not help anyway, since it would be given the same cap and cut off at
    the same place. Raising here would hide the stop reason from the caller and
    turn a recoverable truncation into a dropped field.
    """
    if not expects_json or stop_reason == STOP_LENGTH:
        return
    if parse_json_object(text) is None:
        raise UnusableResponseError(
            f"no JSON object in the {len(text)}-character text response from {model}",
        )


class LLMUnavailableError(RuntimeError):
    """No usable LLM: the provider (and any fallback) refused or was unreachable
    after the built-in retries, or the role isn't configured. Not a bad input, so
    a caller must fail on it rather than degrade the result."""


# Exceptions that mean "the provider/transport failed" and should trigger the
# fallback + count against the circuit breaker. Deliberately EXCLUDES our own
# programming errors (TypeError / ValueError / KeyError / AttributeError) so a
# bug in this code fails loudly instead of silently doubling spend on Claude.
_FALLBACK_ERRORS: tuple[type[BaseException], ...] = (
    openai.APIError,
    anthropic.APIError,
    ValidationError,
    json.JSONDecodeError,
    EmptyResponseError,
    UnusableResponseError,
    TruncatedResponseError,
)

# Transient provider/transport failures that survive the built-in per-call retry
# (the tenacity decorators below use ``reraise=True``, so after the last attempt
# the original error propagates). Callers that run their own attempt-bounded
# outer retry — e.g. the crisis-enrichment drain — should let THESE re-raise so
# the whole unit is retried, instead of swallowing them as a permanent failure
# and producing an empty result. Mirrors the retry sets on both providers.
TRANSIENT_LLM_ERRORS: tuple[type[BaseException], ...] = (
    anthropic.RateLimitError,
    anthropic.APIConnectionError,
    anthropic.InternalServerError,
    openai.RateLimitError,
    openai.APIConnectionError,
    openai.InternalServerError,
)

# Failures that outlive the retries and the fallback and mean no usable LLM: an
# outage, a refused key, exhausted credits. NOT a per-input 4xx (context too long,
# rejected content): that would fail every run on the same signal, never retired.
_LLM_UNAVAILABLE_ERRORS: tuple[type[BaseException], ...] = (
    LLMUnavailableError,
    *TRANSIENT_LLM_ERRORS,
    anthropic.AuthenticationError,
    anthropic.PermissionDeniedError,
    openai.AuthenticationError,
    openai.PermissionDeniedError,
)


def is_llm_unavailable(exc: BaseException) -> bool:
    """True iff ``exc`` means no usable LLM rather than a bad input. A caller that
    degrades on bad model output re-raises these as LLMUnavailableError instead."""
    if isinstance(exc, _LLM_UNAVAILABLE_ERRORS):
        return True
    if not isinstance(exc, (openai.APIStatusError, anthropic.APIStatusError)):
        return False
    # Out of credits: OpenRouter answers 402; Anthropic a 400 naming the credit balance.
    return exc.status_code == 402 or (exc.status_code == 400 and "credit balance" in str(exc).lower())


def is_account_refusal(exc: BaseException) -> bool:
    return is_llm_unavailable(exc) and not isinstance(exc, TRANSIENT_LLM_ERRORS)


def _account_id(scope: str, api_key: str) -> str:
    return hashlib.sha256(f"{scope}\0{api_key}".encode()).hexdigest()[:16]

# New roles fall back to `extraction`'s env vars when their own aren't set.
# Keeps a code deploy safe if it lands before the infra apply that adds the
# per-role vars: pre-apply, `extraction` is still Sonnet, so datapoints /
# narrative correctly stay on Sonnet via this fallback.
_ROLE_ENV_FALLBACK: dict[LLMRole, LLMRole] = {
    "datapoints": "extraction",
    "narrative": "extraction",
    # Signals (classify v1 / group / assess / rewrite) reuse the extraction
    # role's creds unless a dedicated LLM_SIGNAL_* block is set — so the ported
    # pipeline runs with the env that's already configured.
    "signal": "extraction",
    # Translation reuses extraction (haiku) unless LLM_TRANSLATE_* is set —
    # matching clear-pipeline's claude_model_translate = haiku.
    "translate": "extraction",
    # Figure transcription (infographic capture) falls back to the NARRATIVE role
    # (Anthropic/Sonnet), NOT extraction. Extraction may be an OSS/Ollama
    # (openai_compat) backend that can't take image input — which would silently
    # yield null transcriptions. Narrative is vision-capable and higher quality.
    # A dedicated LLM_VISION_* block still overrides this fallback.
    "vision": "narrative",
    # Standalone analysis module (defs/analysis). Falls back to the OSS
    # extraction role's creds unless a dedicated LLM_ANALYSIS_* block is set —
    # so a code deploy is safe before the infra apply that adds the vars, and
    # the module defaults to the cheap OSS backend rather than the pinned
    # Anthropic narrative. Production sets LLM_ANALYSIS_* to DeepSeek via
    # OpenRouter.
    "analysis": "extraction",
    # Adversarial-judge evaluation role (defs/analysis evaluation step). Falls
    # back to the generation role's creds unless a dedicated LLM_ANALYSIS_JUDGE_*
    # block is set. Production sets it to DeepSeek v3.2 via OpenRouter with
    # LLM_ANALYSIS_JUDGE_THINK=true (reasoning on) + a raised max_tokens.
    "analysis_judge": "analysis",
}

# Pydantic bound so `complete_structured` returns the exact subclass the
# caller passed in — not just BaseModel.
TModel = TypeVar("TModel", bound=BaseModel)


def _strip_code_fence(text: str) -> str:
    """Unwrap a markdown ```` ```json … ``` ```` fence around a JSON body.

    Some OpenRouter-hosted models (observed: ``google/gemma-4-26b-a4b-it``)
    return valid JSON but wrap it in a code fence despite
    ``response_format={"type": "json_schema"}``, which then fails
    ``model_validate_json`` at "line 1 column 1" (the backticks). We strip a
    leading fence line (```` ``` ```` or ```` ```json ````) and a trailing
    ```` ``` ````. No-op when the content isn't fenced, so well-behaved
    models are unaffected."""
    s = text.strip()
    if not s.startswith("```"):
        return text
    if s.endswith("```"):
        s = s[:-3].rstrip()  # drop the closing fence
    s = s[3:]  # drop the opening ```
    # Drop an optional language tag (e.g. "json") that runs until the first
    # whitespace/newline — handles both ```json\n{…} and ```json {…} shapes.
    i = 0
    while i < len(s) and s[i].isalpha():
        i += 1
    return s[i:].strip()


class LLMProvider(Protocol):
    """Role-scoped LLM client.

    Instances are cheap to hold and safe to share across coroutines /
    threads — providers create their own HTTP session internally.
    """

    role: LLMRole
    model: str
    provider_name: str
    #: Token usage of the most recent call that returned — ``{"input_tokens",
    #: "output_tokens"}`` — or ``None`` before the first. Read it right after
    #: the call, under the same caveat as ``FallbackProvider.model``: it is
    #: the last call that finished, so keep one provider per sequential job
    #: when spend is recorded (the Task Worker does).
    last_usage: dict[str, int] | None
    #: Cumulative token usage across EVERY call this provider instance has made —
    #: ``{"input_tokens", "output_tokens"}``, starting at zero. Lets a caller sum
    #: a multi-call job (e.g. one situation-analysis generation) by reading it
    #: once at the end, instead of snapshotting ``last_usage`` after each call.
    total_usage: dict[str, int]
    #: Why the most recent ``complete_text`` call stopped. ``STOP_LENGTH`` means
    #: the reply hit ``max_tokens`` and is cut off; any other value is the
    #: provider's own reason; ``None`` before the first call. Same "last call
    #: that finished" caveat as ``last_usage``. Truncation is recorded, not
    #: raised: a short free-text reply (the context prefix) is still usable when
    #: cut off, so the caller decides (the translator must not parse one).
    last_stop_reason: str | None

    def complete_structured(
        self,
        *,
        system: str,
        user: str,
        schema: type[TModel],
        max_tokens: int = DEFAULT_MAX_TOKENS,
        cache_key: str | None = None,
        images: list[tuple[str, bytes]] | None = None,
    ) -> TModel:
        """Call the model and return an instance of ``schema``.

        Args:
            system: system-level instructions (constraints, role framing).
            user:   the actual per-request payload.
            schema: Pydantic model the response must satisfy. Providers
                    coerce whatever raw output they get (tool_use for
                    Anthropic, JSON mode for OpenAI-compatible) through
                    ``schema.model_validate_json``.
            max_tokens: cap on completion length. Kept explicit so an
                        oversized extraction can be diagnosed rather
                        than silently truncated at the provider default.
            cache_key:  opaque identifier for a shareable prefix. When
                        provided AND supported by the provider, the
                        ``system`` block is cached under this key so
                        subsequent calls with the same key skip the
                        prefix cost.
            images:     optional ``(media_type, png_bytes)`` blocks prepended
                        to the user turn for vision transcription. Only the
                        Anthropic provider supports these; OpenAI-compatible
                        providers raise if any are passed.
        """
        ...

    def complete_text(
        self,
        *,
        system: str,
        user: str,
        max_tokens: int = DEFAULT_MAX_TOKENS,
        cache_key: str | None = None,
        images: list[tuple[str, bytes]] | None = None,
        expects_json: bool = False,
    ) -> str:
        """Call the model and return its raw text response (stripped).

        For steps whose output is a single free-text string (e.g. the
        contextual-retrieval prefix), where a JSON schema buys nothing and
        only adds a parse that models fond of ```json fences or empty bodies
        fail on. No structured-output support is required, so this works with
        any chat model. ``cache_key`` behaves as in ``complete_structured``.
        ``images`` behaves as in ``complete_structured`` too — optional
        ``(media_type, bytes)`` blocks prepended to the user turn (Anthropic
        only; OpenAI-compatible providers raise if any are passed).

        ``expects_json`` is for a caller that will parse the reply as a JSON
        object (the translator, which cannot use ``response_format``): the body
        is checked with ``parse_json_object`` and a reply holding no object
        raises ``UnusableResponseError``, so a configured fallback re-serves the
        call rather than the caller reporting junk it cannot use. Leave it off
        for genuinely free-text steps — the contextual-retrieval prefix is
        prose, and rejecting it for having no braces would be nonsense.
        """
        ...


# ────────────────────────────────────────────────────────────────────
# Anthropic — v1 default, unlocks prompt caching for the context step
# ────────────────────────────────────────────────────────────────────


_MODELS_WITHOUT_FORCED_TOOL_CHOICE = (
    "claude-sonnet-5-5", "claude-opus-5-5", "claude-fable-5", "claude-mythos-5",
)


def _forbids_forced_tool_choice(model: str) -> bool:
    return any(name in model for name in _MODELS_WITHOUT_FORCED_TOOL_CHOICE)


_PARAMETER_BLOCK = re.compile(r'<parameter name="[^"]*">(.*?)</parameter>', re.DOTALL)


def _unwrap_parameter_blocks(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _unwrap_parameter_blocks(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_unwrap_parameter_blocks(item) for item in value]
    if not isinstance(value, str):
        return value
    items = _PARAMETER_BLOCK.findall(value)
    if not items or _PARAMETER_BLOCK.sub("", value).strip():
        return value
    return [item.strip() for item in items]


def _validate_with_parameter_repair(schema: type[TModel], payload: Any) -> TModel:
    try:
        return schema.model_validate(payload)
    except ValidationError:
        repaired = _unwrap_parameter_blocks(payload)
        if repaired == payload:
            raise
        validated = schema.model_validate(repaired)
        logger.warning(
            "[LLM] %s tool call wrapped list fields in <parameter> blocks — repaired",
            schema.__name__,
        )
        return validated


class AnthropicProvider:
    """Native Anthropic implementation.

    Uses `messages.create` with a `tools` block wired to the caller's
    Pydantic schema — Claude's tool_use path is stricter about JSON
    shape than plain "respond with JSON" prompting and gives us free
    validation before we hit ``model_validate_json``.
    """

    provider_name = "anthropic"

    def __init__(
        self, *, role: LLMRole, model: str, api_key: str,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ) -> None:
        self.role = role
        self.model = model
        self.last_usage: dict[str, int] | None = None
        self.retry_usage: dict[str, int] | None = None
        self.total_usage: dict[str, int] = {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0}
        self.total_cost_usd: float = 0.0
        self.last_stop_reason: str | None = None
        self._timeout = timeout
        self.account_id = _account_id("anthropic", api_key)
        self._client = anthropic.Anthropic(api_key=api_key, timeout=timeout)

    def _note_usage(self, response: Any) -> None:
        usage = getattr(response, "usage", None)
        if usage is None:
            return
        self.last_usage = {
            "input_tokens": int(getattr(usage, "input_tokens", 0) or 0),
            "output_tokens": int(getattr(usage, "output_tokens", 0) or 0),
            "cache_read_tokens": int(getattr(usage, "cache_read_input_tokens", 0) or 0),
        }
        self.total_usage = _add_usage(self.total_usage, self.last_usage) or self.total_usage
        self.total_cost_usd += usd_for(self.model, self.last_usage)

    def complete_structured(
        self,
        *,
        system: str,
        user: str,
        schema: type[TModel],
        max_tokens: int = DEFAULT_MAX_TOKENS,
        cache_key: str | None = None,
        images: list[tuple[str, bytes]] | None = None,
    ) -> TModel:
        return run_structured_ladder(
            self,
            lambda cap, timeout: self._structured_once(
                system=system, user=user, schema=schema, max_tokens=cap, timeout=timeout,
                cache_key=cache_key, images=images,
            ),
            max_tokens=max_tokens,
            base_seconds=self._timeout,
        )

    @retry(
        retry=retry_if_exception(_retry_structured_call),
        wait=wait_exponential(multiplier=2, min=2, max=60),
        stop=stop_after_attempt(4),
        reraise=True,
        before_sleep=_carry_retry_usage,
    )
    def _structured_once(
        self,
        *,
        system: str,
        user: str,
        schema: type[TModel],
        max_tokens: int,
        timeout: float,
        cache_key: str | None,
        images: list[tuple[str, bytes]] | None,
    ) -> TModel:
        # `system` accepts either a string or a list of content blocks;
        # the list form is what unlocks per-block cache_control. We
        # always send the list form so the shape is stable, and only
        # attach cache_control when the caller opted in.
        system_blocks: list[dict[str, Any]] = [
            {"type": "text", "text": system},
        ]
        if cache_key is not None:
            # Anthropic doesn't take our key verbatim; the cache is
            # content-addressed. We log the caller's intent for
            # diagnostics, but the actual dedup happens automatically
            # from the block bytes.
            system_blocks[0]["cache_control"] = {"type": "ephemeral"}
            logger.debug(
                "[LLM] anthropic prompt-cache enabled for role=%s cache_key=%s",
                self.role, cache_key,
            )

        # Vision transcription (infographic capture): `images` prepends the
        # cropped figure(s) as base64 blocks before the text instruction.
        tool = _pydantic_to_anthropic_tool(schema)
        tool_choice: ToolChoiceParam
        if _forbids_forced_tool_choice(self.model):
            system_blocks.append({
                "type": "text",
                "text": f"Call the {tool['name']} tool exactly once; put your entire answer in its input.",
            })
            tool_choice = {"type": "auto", "disable_parallel_tool_use": True}
        else:
            tool_choice = {"type": "tool", "name": tool["name"]}
        response = self._client.messages.create(
            model=self.model,
            max_tokens=max_tokens,
            timeout=timeout,
            system=system_blocks,
            tools=[tool],
            tool_choice=tool_choice,
            messages=[{"role": "user", "content": _anthropic_user_content(user, images)}],
        )
        self._note_usage(response)
        self.last_stop_reason = _normalise_stop_reason(getattr(response, "stop_reason", None))
        # A cut-off tool call arrives as `{}`, which an all-defaults schema would accept as "nothing found".
        if self.last_stop_reason == STOP_LENGTH:
            raise TruncatedResponseError(
                f"{self.model} stopped at max_tokens={max_tokens} before finishing the tool call",
            )

        for block in response.content:
            if block.type == "tool_use" and block.name == tool["name"]:
                return _validate_with_parameter_repair(schema, block.input)

        # Fallback: the model returned free text instead of the tool
        # (extremely rare with `tool_choice` forcing the tool). Try to
        # parse as raw JSON so we don't drop the call entirely.
        text = "".join(getattr(b, "text", "") for b in response.content).strip()
        return schema.model_validate_json(text)

    @retry(
        retry=retry_if_exception_type(
            (
                anthropic.RateLimitError,
                anthropic.APIConnectionError,
                anthropic.InternalServerError,
            ),
        ),
        wait=wait_exponential(multiplier=2, min=2, max=60),
        stop=stop_after_attempt(4),
        reraise=True,
    )
    def complete_text(
        self,
        *,
        system: str,
        user: str,
        max_tokens: int = DEFAULT_MAX_TOKENS,
        cache_key: str | None = None,
        images: list[tuple[str, bytes]] | None = None,
        expects_json: bool = False,
    ) -> str:
        system_blocks: list[dict[str, Any]] = [{"type": "text", "text": system}]
        if cache_key is not None:
            system_blocks[0]["cache_control"] = {"type": "ephemeral"}
        # Haiku 5.5 thinks before answering and cannot be told not to
        # (`thinking: {"type": "disabled"}` is rejected above `high` effort),
        # so the lever is effort — and its default is `medium`, not `low`.
        # Passed as an argument rather than splatted from a dict: `**kwargs`
        # defeats the SDK's typed overloads, which is what the `ty` gate
        # flagged (no-matching-overload).
        output_config: Any = (
            {"effort": "low"} if "claude-haiku-5-5" in self.model else anthropic.omit
        )
        response = self._client.messages.create(
            model=self.model,
            max_tokens=max_tokens,
            system=system_blocks,
            messages=[{"role": "user", "content": _anthropic_user_content(user, images)}],
            output_config=output_config,
        )
        self._note_usage(response)
        self.last_stop_reason = _normalise_stop_reason(getattr(response, "stop_reason", None))
        # Trimmed here, deterministically, for two reasons: this method's
        # contract is "the raw text response (stripped)", and
        # `_strip_code_fence` is a NO-OP on an unfenced body (it returns `text`
        # untouched) — so without it a whitespace-only reply passed `not text`
        # and came back as a successful "   ", the very thing the next comment
        # says must not happen (clear C-1635).
        text = _strip_code_fence("".join(getattr(b, "text", "") for b in response.content)).strip()
        if not text:
            raise EmptyResponseError(f"empty text response from {self.model}")
        _require_json(text, self.model, expects_json, self.last_stop_reason)
        return text


def _anthropic_user_content(user: str, images: list[tuple[str, bytes]] | None) -> Any:
    """Build the Anthropic user-turn content. Plain text calls send `user` as a
    bare string; vision calls (infographic capture) prepend each image as a
    base64 block before the text instruction."""
    if not images:
        return user
    content: list[dict[str, Any]] = [
        {
            "type": "image",
            "source": {
                "type": "base64",
                "media_type": media_type,
                "data": base64.standard_b64encode(data).decode("ascii"),
            },
        }
        for media_type, data in images
    ]
    content.append({"type": "text", "text": user})
    return content


def _pydantic_to_anthropic_tool(schema: type[BaseModel]) -> dict[str, Any]:
    """Convert a Pydantic model into an Anthropic tool schema.

    Uses the model's own JSON schema so field types, enums, and
    descriptions all round-trip — Claude sees exactly what a caller
    typed on the Python side.
    """
    return {
        "name": f"emit_{schema.__name__.lower()}",
        "description": schema.__doc__ or f"Emit a {schema.__name__} object.",
        "input_schema": schema.model_json_schema(),
    }


# ────────────────────────────────────────────────────────────────────
# OpenAI-compatible — v2 OSS default via Together / Fireworks / vLLM
# ────────────────────────────────────────────────────────────────────


def _to_strict_json_schema(node: Any) -> Any:
    """Rewrite a Pydantic JSON schema into an OpenAI **strict**-mode valid one so
    providers can grammar-constrain decoding instead of free-generating.

    `model_json_schema()` omits the two things strict mode mandates: every object
    must carry `additionalProperties: false`, and its `required` must list ALL
    property names (optional fields stay nullable via their existing `anyOf`
    `null`). Without this, `strict: true` is silently a no-op — the model is
    unconstrained and can run a string value into a repetition loop that never
    closes (the "EOF while parsing a string" truncation). Applied recursively so
    `$defs` (e.g. `LocationRef`) are strict too."""
    if isinstance(node, dict):
        out = {k: _to_strict_json_schema(v) for k, v in node.items()}
        # Closed-key map — `dict[Literal[...], X]` (the ADR-0009 `by_<axis>`
        # categorical breakdowns). Pydantic renders it as `additionalProperties:
        # <value schema>` + `propertyNames.enum` with NO `properties`, which strict
        # mode rejects (it mandates `additionalProperties: false` and forbids
        # `propertyNames`). Expand it into explicit `properties` — one per enum
        # key, each nullable so a cell can be absent while still satisfying
        # strict's "every property in `required`" rule (reviewer P2). Without this
        # the v5 backfill 400s on any domain carrying a categorical map.
        property_names = out.get("propertyNames")
        enum_keys = (
            property_names.get("enum")
            if isinstance(property_names, dict) else None
        )
        if (
            out.get("type") == "object"
            and isinstance(enum_keys, list)
            and isinstance(out.get("additionalProperties"), dict)
        ):
            value_schema = out["additionalProperties"]
            out["properties"] = {
                key: {"anyOf": [value_schema, {"type": "null"}]} for key in enum_keys
            }
            out["additionalProperties"] = False
            out["required"] = list(enum_keys)
            out.pop("propertyNames", None)
            return out
        if out.get("type") == "object" and isinstance(out.get("properties"), dict):
            out["additionalProperties"] = False
            out["required"] = list(out["properties"].keys())
        return out
    if isinstance(node, list):
        return [_to_strict_json_schema(v) for v in node]
    return node


def _openai_usage(raw: Any) -> dict[str, int] | None:
    usage = getattr(raw, "usage", None)
    if usage is None:
        return None
    details = getattr(usage, "prompt_tokens_details", None)
    cached = int(getattr(details, "cached_tokens", 0) or 0) if details is not None else 0
    return {
        "input_tokens": int(getattr(usage, "prompt_tokens", 0) or 0),
        "output_tokens": int(getattr(usage, "completion_tokens", 0) or 0),
        "cache_read_tokens": cached,
    }


def _add_usage(a: dict[str, int] | None, b: dict[str, int] | None) -> dict[str, int] | None:
    if a is None:
        return b
    if b is None:
        return a
    return {k: a.get(k, 0) + b.get(k, 0) for k in ("input_tokens", "output_tokens", "cache_read_tokens")}


class OpenAICompatibleProvider:
    """Provider for any /v1/chat/completions endpoint.

    Together AI, Fireworks, DeepInfra, and self-hosted vLLM all expose
    the OpenAI wire format. Model name differs — that's what
    ``LLM_<role>_MODEL`` sets. Base URL differs — that's what
    ``LLM_<role>_BASE_URL`` sets.

    Structured output is done via ``response_format={"type":
    "json_schema", …}`` with a STRICT-valid schema (``_to_strict_json_schema``)
    so a capable provider grammar-constrains decoding; falls back to plain
    ``json_object`` mode with a Pydantic-guided retry when a role opts out.
    """

    provider_name = "openai_compat"

    def __init__(
        self,
        *,
        role: LLMRole,
        model: str,
        base_url: str,
        api_key: str,
        json_schema_mode: bool = True,
        disable_thinking: bool = False,
        enable_thinking: bool = False,
        require_parameters: bool = False,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ) -> None:
        self.role = role
        self.model = model
        self.last_usage: dict[str, int] | None = None
        self.retry_usage: dict[str, int] | None = None
        self.total_usage: dict[str, int] = {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0}
        self.total_cost_usd: float = 0.0
        self.last_stop_reason: str | None = None
        self._json_schema_mode = json_schema_mode
        self._timeout = timeout
        self.account_id = _account_id(base_url, api_key)
        self._client = openai.OpenAI(base_url=base_url, api_key=api_key, timeout=timeout)
        # Non-standard request-body fields sent via the OpenAI `extra_body`:
        #  - think:false / reasoning.enabled:false — reasoning ("thinking") models
        #    default to emitting reasoning tokens, which count against max_tokens, so
        #    a short-output role (context, max_tokens=200) comes back with empty
        #    `content`. The two providers name the switch differently: Ollama Cloud
        #    reads `think`, OpenRouter reads `reasoning.enabled`. We send BOTH — each
        #    is a no-op on the provider that doesn't recognise it — so disabling
        #    thinking works whether the role is wired to Ollama or OpenRouter. (Note
        #    `reasoning.exclude:true` would NOT help: the model still reasons and
        #    still spends the tokens; only `enabled:false` frees them for content.)
        #  - provider.require_parameters — OpenRouter routes a model across several
        #    backends; only some honour `response_format`. This forces routing to a
        #    backend that supports every requested param, so structured output is
        #    actually enforced (not silently dropped → free-form → truncation).
        #    Applied ONLY to complete_structured (see `_request_extra_kwargs`): it
        #    is meaningful only when `response_format` is sent. On a plain
        #    complete_text call it would make OpenRouter ALSO require support for
        #    every other body field — notably the `reasoning` off-switch above —
        #    and a non-reasoning model's endpoints don't advertise `reasoning`, so
        #    the whole request 404s ("Filter by Parameters"). Keeping it off the
        #    text path is what lets a non-reasoning model (e.g. the qwen translate
        #    primary) route while reasoning is still being disabled.
        #  - think:true / reasoning.enabled:true — the inverse: a reasoning model
        #    (e.g. DeepSeek V3.2 via OpenRouter) may default to NON-thinking, so an
        #    accuracy-critical role like the adversarial judge must EXPLICITLY turn
        #    reasoning on (and be given a raised max_tokens so the reasoning tokens
        #    don't starve the JSON). `disable_thinking` wins if both are set.
        # No-ops on providers that ignore unknown body fields.
        base_extra_body: dict[str, Any] = {}
        if disable_thinking:
            base_extra_body["think"] = False
            base_extra_body["reasoning"] = {"enabled": False}
        elif enable_thinking:
            base_extra_body["think"] = True
            base_extra_body["reasoning"] = {"enabled": True}
        self._base_extra_body = base_extra_body
        self._require_parameters = require_parameters

    def _request_extra_kwargs(self, *, structured: bool) -> dict[str, Any]:
        """Per-call ``extra_body``: the shared think/reasoning switches always,
        plus ``provider.require_parameters`` ONLY on a structured (response_format)
        call — never on complete_text (see __init__ for why)."""
        body = dict(self._base_extra_body)
        if structured and self._require_parameters:
            body["provider"] = {"require_parameters": True}
        return {"extra_body": body} if body else {}

    def _raise_if_cut_off(self, choice: Any, max_tokens: int) -> None:
        self.last_stop_reason = _normalise_stop_reason(getattr(choice, "finish_reason", None))
        if self.last_stop_reason == STOP_LENGTH:
            raise TruncatedResponseError(
                f"{self.model} stopped at max_tokens={max_tokens} before finishing the structured reply",
            )

    def complete_structured(
        self,
        *,
        system: str,
        user: str,
        schema: type[TModel],
        max_tokens: int = DEFAULT_MAX_TOKENS,
        cache_key: str | None = None,
        images: list[tuple[str, bytes]] | None = None,
    ) -> TModel:
        return run_structured_ladder(
            self,
            lambda cap, timeout: self._structured_once(
                system=system, user=user, schema=schema, max_tokens=cap, timeout=timeout,
                cache_key=cache_key, images=images,
            ),
            max_tokens=max_tokens,
            base_seconds=self._timeout,
        )

    @retry(
        retry=retry_if_exception(_retry_structured_call),
        wait=wait_exponential(multiplier=2, min=2, max=60),
        stop=stop_after_attempt(4),
        reraise=True,
        before_sleep=_carry_retry_usage,
    )
    def _structured_once(
        self,
        *,
        system: str,
        user: str,
        schema: type[TModel],
        max_tokens: int,
        timeout: float,
        cache_key: str | None,
        images: list[tuple[str, bytes]] | None,
    ) -> TModel:
        # cache_key is intentionally unused today — most OSS-hosted
        # providers don't expose caching yet. Kept in the signature so
        # switching back and forth doesn't touch call sites.
        del cache_key
        # Vision transcription is Anthropic-only in v1. Fail loudly rather than
        # silently dropping the image and transcribing an empty prompt.
        if images:
            raise NotImplementedError(
                "image input is only supported by the Anthropic provider; "
                "set LLM_VISION_* (or LLM_EXTRACTION_*) to an Anthropic model",
            )

        response_format: dict[str, Any]
        if self._json_schema_mode:
            response_format = {
                "type": "json_schema",
                "json_schema": {
                    "name": schema.__name__,
                    "schema": _to_strict_json_schema(schema.model_json_schema()),
                    "strict": True,
                },
            }
        else:
            response_format = {"type": "json_object"}

        raw = self._client.chat.completions.create(
            model=self.model,
            max_tokens=max_tokens,
            timeout=timeout,
            messages=[
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            response_format=response_format,  # type: ignore[arg-type]
            **self._request_extra_kwargs(structured=True),
        )
        self.last_usage = _openai_usage(raw)
        self.total_usage = _add_usage(self.total_usage, self.last_usage) or self.total_usage
        self.total_cost_usd += usd_for(self.model, self.last_usage)
        if not raw.choices:
            raise EmptyResponseError(f"no choices from {self.model}")
        self._raise_if_cut_off(raw.choices[0], max_tokens)
        text = _strip_code_fence(raw.choices[0].message.content or "")
        try:
            return schema.model_validate_json(text)
        except (ValidationError, json.JSONDecodeError) as exc:
            # Single-shot repair: hand the previous raw output back with
            # the validation error attached. Llama tends to converge on
            # the second attempt when told exactly what it violated.
            logger.warning(
                "[LLM] %s parse failed for %s, retrying with feedback: %s",
                self.model, schema.__name__, exc,
            )
            repair = self._client.chat.completions.create(
                model=self.model,
                max_tokens=max_tokens,
                timeout=timeout,
                messages=[
                    {"role": "system", "content": system},
                    {"role": "user", "content": user},
                    {"role": "assistant", "content": text},
                    {
                        "role": "user",
                        "content": (
                            "The previous response failed JSON schema validation: "
                            f"{exc}. Re-emit ONLY the JSON, matching the schema exactly."
                        ),
                    },
                ],
                response_format=response_format,  # type: ignore[arg-type]
                **self._request_extra_kwargs(structured=True),
            )
            repair_usage = _openai_usage(repair)
            self.last_usage = _add_usage(self.last_usage, repair_usage)
            self.total_usage = _add_usage(self.total_usage, repair_usage) or self.total_usage
            self.total_cost_usd += usd_for(self.model, repair_usage)
            self._raise_if_cut_off(repair.choices[0], max_tokens)
            repaired_text = _strip_code_fence(repair.choices[0].message.content or "")
            return schema.model_validate_json(repaired_text)

    @retry(
        retry=retry_if_exception_type(
            (
                openai.RateLimitError,
                openai.APIConnectionError,
                openai.InternalServerError,
            ),
        ),
        wait=wait_exponential(multiplier=2, min=2, max=60),
        stop=stop_after_attempt(4),
        reraise=True,
    )
    def complete_text(
        self,
        *,
        system: str,
        user: str,
        max_tokens: int = DEFAULT_MAX_TOKENS,
        cache_key: str | None = None,
        images: list[tuple[str, bytes]] | None = None,
        expects_json: bool = False,
    ) -> str:
        # No response_format — plain chat completion. No JSON to parse, so any
        # chat model works regardless of structured-output support.
        del cache_key  # not cached on OSS routes yet (see complete_structured)
        if images:
            raise NotImplementedError(
                "image input is only supported by the Anthropic provider; "
                "set LLM_VISION_* (or LLM_EXTRACTION_*) to an Anthropic model",
            )
        raw = self._client.chat.completions.create(
            model=self.model,
            max_tokens=max_tokens,
            messages=[
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            **self._request_extra_kwargs(structured=False),
        )
        self.last_usage = _openai_usage(raw)
        self.total_usage = _add_usage(self.total_usage, self.last_usage) or self.total_usage
        self.total_cost_usd += usd_for(self.model, self.last_usage)
        if not raw.choices:
            raise EmptyResponseError(f"no choices from {self.model}")
        self.last_stop_reason = _normalise_stop_reason(
            getattr(raw.choices[0], "finish_reason", None),
        )
        # Cheap OSS models wrap free text in ```fences``` (the same reason
        # complete_structured strips them). And an empty/whitespace body is a
        # FAILURE, not a successful "" — returning it would silently poison this
        # chunk's context embedding, so raise to trigger the fallback + breaker.
        text = _strip_code_fence(raw.choices[0].message.content or "").strip()
        if not text:
            raise EmptyResponseError(f"empty text response from {self.model}")
        _require_json(text, self.model, expects_json, self.last_stop_reason)
        return text


# ────────────────────────────────────────────────────────────────────
# Resilience — never let a flaky model block the pipeline
# ────────────────────────────────────────────────────────────────────


class FallbackProvider:
    """Primary model with a reliable fallback, so a flaky/hung primary can
    never stall the pipeline or drop a unit of work.

    On a primary **provider failure** (timeout after retries, empty response,
    unparseable JSON — the ``_FALLBACK_ERRORS`` set; our own programming errors
    deliberately propagate instead), the same call is transparently re-served by
    the ``fallback`` provider (typically Claude). A per-provider **circuit
    breaker** trips after ``open_after`` consecutive primary failures and
    routes straight to the fallback for ``cooldown_seconds`` — so once a model
    is clearly down we stop paying its timeout on every call, and the batch
    keeps moving at fallback speed instead of grinding.

    Duck-types ``LLMProvider`` (``complete_structured`` / ``complete_text``).
    """

    def __init__(
        self,
        primary: LLMProvider,
        fallback: LLMProvider,
        *,
        open_after: int = 2,
        cooldown_seconds: float = 300.0,
    ) -> None:
        self._primary = primary
        self._fallback = fallback
        self._open_after = open_after
        self._cooldown = cooldown_seconds
        self._consecutive_failures = 0
        self._open_until = 0.0
        self._lock = threading.Lock()
        self.role = primary.role
        # The model that ACTUALLY served the most recent call, guarded by the
        # same lock as the breaker state.
        self._served_model = primary.model
        self.provider_name = f"{primary.provider_name}->fallback:{fallback.provider_name}"
        self._shares_account = (
            primary.provider_name, getattr(primary, "account_id", None),
        ) == (fallback.provider_name, getattr(fallback, "account_id", None))

    @property
    def last_usage(self) -> dict[str, int] | None:
        """Usage of the most recent call, from whichever provider served it."""
        with self._lock:
            served = self._fallback if self._served_model == self._fallback.model else self._primary
        return getattr(served, "last_usage", None)

    @property
    def last_stop_reason(self) -> str | None:
        """Stop reason of the most recent ``complete_text`` call, from whichever
        provider served it."""
        with self._lock:
            served = self._fallback if self._served_model == self._fallback.model else self._primary
        return getattr(served, "last_stop_reason", None)

    @property
    def total_usage(self) -> dict[str, int]:
        """Cumulative usage across every call this instance served — the sum of
        the primary's and the fallback's running totals (each child tallies the
        calls routed to it, so summing covers a job that spilled to fallback)."""
        return _add_usage(
            getattr(self._primary, "total_usage", None),
            getattr(self._fallback, "total_usage", None),
        ) or {"input_tokens": 0, "output_tokens": 0, "cache_read_tokens": 0}

    @property
    def total_cost_usd(self) -> float:
        return float(getattr(self._primary, "total_cost_usd", 0.0) or 0.0) + float(
            getattr(self._fallback, "total_cost_usd", 0.0) or 0.0
        )

    @property
    def model(self) -> str:
        """Model that served the most recent call. Call sites persist `llm.model`
        as provenance (`extracted_by_model`, the debug snapshot, `generated_by_
        model`) AFTER the call, so returning the last-served model keeps that
        honest: primary healthy → primary; breaker open → the fallback that
        actually produced the row. Reflects whichever call finished last under a
        provider shared across concurrent calls — fine for the sequential
        per-report extraction path this runs on."""
        with self._lock:
            return self._served_model

    @property
    def primary_model(self) -> str:
        return self._primary.model

    def _breaker_open(self) -> bool:
        with self._lock:
            return time.monotonic() < self._open_until

    def _record(self, *, ok: bool) -> None:
        with self._lock:
            if ok:
                self._consecutive_failures = 0
                return
            self._consecutive_failures += 1
            if self._consecutive_failures >= self._open_after:
                self._open_until = time.monotonic() + self._cooldown
                self._consecutive_failures = 0
                logger.warning(
                    "[LLM] circuit OPEN for %s — routing to fallback %s for %.0fs",
                    self._primary.model, self._fallback.model, self._cooldown,
                )

    def _call(self, method: str, kwargs: dict[str, Any]) -> Any:
        if not self._breaker_open():
            try:
                result = getattr(self._primary, method)(**kwargs)
                self._record(ok=True)
                with self._lock:
                    self._served_model = self._primary.model
                return result
            except _FALLBACK_ERRORS as exc:
                if self._shares_account and is_account_refusal(exc):
                    raise LLMUnavailableError(f"{self._primary.model}: {exc}") from exc
                # Only provider/transport/parse/empty failures fall back. A
                # TypeError/ValueError from our own code propagates instead of
                # silently tripping the breaker and doubling spend on Claude.
                if isinstance(exc, TruncatedResponseError):
                    if self._fallback.model == self._primary.model:
                        raise
                else:
                    self._record(ok=False)
                logger.warning(
                    "[LLM] primary %s failed (%s) — falling back to %s",
                    self._primary.model, exc, self._fallback.model,
                )
        result = getattr(self._fallback, method)(**kwargs)
        with self._lock:
            self._served_model = self._fallback.model
        return result

    def complete_structured(self, **kwargs: Any) -> Any:
        return self._call("complete_structured", kwargs)

    def complete_text(self, **kwargs: Any) -> Any:
        return self._call("complete_text", kwargs)


class _TelemetryProvider:
    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self._requested = getattr(inner, "primary_model", None) or getattr(inner, "model", "")

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def _record(self, before_usage: dict, before_cost: float) -> None:
        served = getattr(self._inner, "model", "") or ""
        delta = usage_delta(before_usage, usage_snapshot(self._inner))
        cost = max(0.0, cost_snapshot(self._inner) - before_cost)
        if not any(delta.values()) and not cost:
            return
        record_llm_call(
            role=getattr(self._inner, "role", ""),
            model_requested=self._requested,
            model_served=served,
            fallback_used=served != self._requested,
            usage=delta,
            cost_usd=cost,
        )

    def complete_structured(self, **kwargs: Any) -> Any:
        before_usage = usage_snapshot(self._inner)
        before_cost = cost_snapshot(self._inner)
        try:
            return self._inner.complete_structured(**kwargs)
        finally:
            self._record(before_usage, before_cost)

    def complete_text(self, **kwargs: Any) -> Any:
        before_usage = usage_snapshot(self._inner)
        before_cost = cost_snapshot(self._inner)
        try:
            return self._inner.complete_text(**kwargs)
        finally:
            self._record(before_usage, before_cost)


# ────────────────────────────────────────────────────────────────────
# Factory
# ────────────────────────────────────────────────────────────────────


def get_llm_environment_variable(role: LLMRole, name: str, *, required: bool) -> str | None:
    """Value of LLM_<ROLE>_<NAME>, else of the whole chain of roles `role` falls back to."""
    seen: set[str] = set()
    cur: str | None = role
    val: str | None = None
    while cur and cur not in seen:
        val = os.environ.get(f"LLM_{cur.upper()}_{name}")
        if val:
            break
        seen.add(cur)
        cur = _ROLE_ENV_FALLBACK.get(cur)
    if not val and required:
        raise RuntimeError(
            f"Missing env var LLM_{role.upper()}_{name}. "
            "Set it in .env or export it.",
        )
    return val


def make_llm_provider(role: LLMRole) -> LLMProvider:
    """Instantiate the LLM provider configured for ``role``.

    Reads env vars scoped by role so each role can point at a different
    provider / model without conflict:

      LLM_<ROLE>_PROVIDER   = "anthropic" | "openai_compat"
      LLM_<ROLE>_MODEL      = e.g. "claude-haiku-4-5", "meta-llama/…"
      LLM_<ROLE>_API_KEY    = provider API key
      LLM_<ROLE>_BASE_URL   = required for "openai_compat" only
      LLM_<ROLE>_THINK      = "true" to EXPLICITLY enable reasoning for a model
                              that defaults to non-thinking (judge role); pair
                              with a raised max_tokens. THINK overrides an
                              inherited NO_THINK.
      LLM_<ROLE>_NO_THINK   = "true" to disable an Ollama thinking model's
                              reasoning (sent as `think: false`) — otherwise a
                              short-output role gets an empty `content`.
      LLM_<ROLE>_REQUIRE_PARAMETERS
                            = "true" to send OpenRouter's
                              `provider.require_parameters` so it only routes to a
                              backend that honours `response_format` — needed for
                              structured output to actually be enforced (openai_compat).

    A missing role-scoped var falls back along the whole ``_ROLE_ENV_FALLBACK``
    chain (e.g. ``analysis_judge`` → ``analysis`` → ``extraction``), so a
    deployment that configures only an upstream role still serves the rest.
    """
    provider = (get_llm_environment_variable(role, "PROVIDER", required=False) or "anthropic").strip().lower()
    model = get_llm_environment_variable(role, "MODEL", required=True)
    api_key = get_llm_environment_variable(role, "API_KEY", required=True)
    assert model is not None and api_key is not None  # narrow for type-checkers

    # Disable a reasoning model's thinking for this role (reasoning models emit
    # reasoning tokens that count against max_tokens, emptying `content` on a
    # short-output role like context/enrich). Applied to BOTH the primary and the
    # fallback: when the fallback is also a reasoning OSS model (e.g. an OpenRouter
    # nemotron), leaving it on reasons it into an empty response. Harmless on a
    # Claude fallback (AnthropicProvider ignores the flag) and on a non-reasoning
    # model (the switch is a no-op).
    no_think = (get_llm_environment_variable(role, "NO_THINK", required=False) or "").strip().lower() in ("1", "true", "yes")
    # Inverse switch: explicitly turn reasoning ON for a role whose model defaults
    # to non-thinking (the adversarial judge).
    think = (get_llm_environment_variable(role, "THINK", required=False) or "").strip().lower() in ("1", "true", "yes")
    # An explicit THINK=true overrides NO_THINK. This matters because a role can
    # INHERIT NO_THINK from its fallback role (_ROLE_ENV_FALLBACK) — e.g. the
    # judge (analysis_judge) inherits LLM_ANALYSIS_NO_THINK=true — but must still
    # reason. Only THINK-opted roles are affected; everything else is unchanged.
    if think:
        no_think = False
    # Force OpenRouter to route to a backend that honours `response_format`;
    # without it a "supports structured outputs" model can still land on a
    # backend that ignores the schema → free-form output → truncation.
    require_params = (get_llm_environment_variable(role, "REQUIRE_PARAMETERS", required=False) or "").strip().lower() in ("1", "true", "yes")

    def _construct(
        prov: str, mdl: str, key: str, base_url: str | None, *,
        disable_thinking: bool = False, enable_thinking: bool = False,
        require_parameters: bool = False,
    ) -> LLMProvider:
        if prov == "anthropic":
            return AnthropicProvider(role=role, model=mdl, api_key=key)
        if prov == "openai_compat":
            if not base_url:
                raise RuntimeError(
                    f"openai_compat needs a BASE_URL (role {role}).",
                )
            return OpenAICompatibleProvider(
                role=role, model=mdl, base_url=base_url, api_key=key,
                disable_thinking=disable_thinking,
                enable_thinking=enable_thinking,
                require_parameters=require_parameters,
            )
        raise ValueError(
            f"Unsupported provider {prov!r} for role {role}. "
            "Expected 'anthropic' or 'openai_compat'.",
        )

    primary = _construct(
        provider, model, api_key,
        get_llm_environment_variable(role, "BASE_URL", required=(provider == "openai_compat")),
        disable_thinking=no_think,
        enable_thinking=think,
        require_parameters=require_params,
    )

    # Optional reliable fallback. When a (typically cheap/OSS) primary fails or
    # hangs — after its short timeout + retries — the same call is re-served by
    # this provider so the pipeline never stalls or drops work. A circuit
    # breaker then routes straight to the fallback while the primary stays down.
    # Configure with LLM_<ROLE>_FALLBACK_{PROVIDER,MODEL,API_KEY,BASE_URL}.
    fb_model = get_llm_environment_variable(role, "FALLBACK_MODEL", required=False)
    fb_key = get_llm_environment_variable(role, "FALLBACK_API_KEY", required=False)
    if bool(fb_model) != bool(fb_key):
        # A half-set fallback (e.g. a typo'd key var) would otherwise silently
        # run a bare cheap primary with NO fallback and NO breaker — the exact
        # opposite of what ADR-0003 makes mandatory for a non-Claude backfill.
        logger.warning(
            "[LLM] role=%s has a PARTIAL fallback config (FALLBACK_MODEL=%s, "
            "FALLBACK_API_KEY set=%s) — fallback + circuit breaker are DISABLED. "
            "Set both, or neither.",
            role, fb_model or "(unset)", bool(fb_key),
        )
    if fb_model and fb_key:
        fb_provider = (get_llm_environment_variable(role, "FALLBACK_PROVIDER", required=False) or "anthropic").strip().lower()
        fallback = _construct(
            fb_provider, fb_model, fb_key, get_llm_environment_variable(role, "FALLBACK_BASE_URL", required=False),
            disable_thinking=no_think, enable_thinking=think,
            require_parameters=require_params,
        )
        logger.info(
            "[LLM] role=%s primary=%s with fallback=%s", role, model, fb_model,
        )
        return cast("LLMProvider", _TelemetryProvider(FallbackProvider(primary, fallback)))
    return cast("LLMProvider", _TelemetryProvider(primary))
