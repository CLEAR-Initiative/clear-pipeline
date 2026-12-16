---
status: staging
date: 2026-12-16
---

# A fallback that bills the same account is not tried

A fallback exists so a second model can answer what the first could not. That
holds for a timeout, a rate limit, an empty body, unparseable JSON, or one
model's outage. It does not hold when the **account** refused: an exhausted
balance or a revoked key refuses every model it bills, so the second call buys
the same refusal at the second model's price.

Dev showed the cost. On 2026-12-15 the translate role ran
`claude-haiku-5-5` with `claude-opus-5-5` behind it, both on the same Anthropic
key. The balance ran out at 16:21:43 UTC, and between 14:56 and 19:07 the logs
hold 830 falls to Opus, 828 of them an HTTP 400 reading "Your credit balance is
too low to access the Anthropic API" — against 2 genuine timeouts. The 1,662
credit-balance 400s in that window are exactly two per logical call: the primary
refused, and the fallback refused the same way.

An exhausted balance arrives as a **400**, not a 401 or 403, so it lands in
`_FALLBACK_ERRORS` beside every other provider error and reaches the fallback
like any recoverable fault.

## The decision

`FallbackProvider` does not call the fallback when the error is an account
refusal **and** the fallback bills the same account. It raises
`LLMUnavailableError` instead.

Two things that decision deliberately keeps:

- **A different account still gets its attempt.** Once translate's fallback
  moved to OpenRouter, an empty Anthropic balance is exactly the case the
  fallback should answer, and it does. The guard compares the account, not the
  provider name — OpenRouter and Ollama both report `openai_compat`, and a role
  may hold a second key of the same provider on purpose.
- **A per-input 400 keeps its fallback.** "Context too long" is the same status
  code but a property of that one call, and a roomier model can answer it.
  `is_account_refusal` is therefore "unavailable, and not transient", not "is a
  400".

The breaker stays closed on a refusal. The account failed, not the model, so the
primary must serve the next call the moment the balance returns rather than sit
out a cooldown.

## Why the loop stops too

Classifying the error is not enough while a caller treats it as one item's
problem. `translate`'s drain caught `Exception` per entity, logged it, and moved
to the next — so one empty balance became a queue walked end to end, two doomed
calls per entity. It now re-raises when `is_llm_unavailable` says there is no
usable LLM, which is what `providers/location.py` already did. The queue rows
stay queued, so a later drain picks them up.

The same per-item `except Exception` sits around LLM calls in roughly twenty
other modules under `defs/`. They are not changed here; the provider-level guard
halves the waste for all of them, and the rest is its own ticket.

Source: `src/clear_pipeline/providers/llm.py`,
`src/clear_pipeline/defs/signals/stages.py`
