---
status: staging
date: 2026-12-21
---

# GlitchTip gets no frame local variables

The sentry-sdk default `include_local_variables=True` sends the local
variables of every stack frame with each exception. A privacy review of the
hotline on 5 Nov 2026 asked whether that can carry message text (#1996).

It can, and it already does on prod.

Measured on 21 Dec 2026 over the most recent exception events in GlitchTip:

| Environment | Events read | Frames | Frames with local variables |
|---|---|---|---|
| dev | 351 | 7,087 | 7,072 |
| prod | 78 | 1,207 | 1,167 |

The text does not travel in a hotline frame. `_enrich_one_message` builds the
prompt from the message text, the sender reference and the sent time, and
passes it as `user` into `complete_structured`. Two frames lower,
`providers/llm.py` holds `system` and `user` as locals and `_call` holds
`kwargs`. Lower again, the Anthropic SDK's `_base_client.py:request` holds the
whole request body as `options` and `input_options`: on prod the largest of
those strings is 16,271 characters. Calls on that path fail often, so the
frames are captured often.

The `EventScrubber` that `init_sentry` already installs cannot stop this. It
matches field names against a denylist, and `user`, `kwargs` and `options` are
not secrets by name. Only turning the capture off removes them.

## The decision

`init_sentry` passes `include_local_variables=False`.

The cost is debugging detail. A GlitchTip event keeps the exception type, the
message, the full stack and each frame's source lines, which is what a reader
uses first. It loses the values the code held, so a bug that depends on one
input now needs the Dagster run logs as well.

Two things this does not do, so a reader does not expect them:

- It does not stop the SDK sending source code. Each frame still carries
  `pre_context`, `context_line` and `post_context`. Those lines come from the
  repository, not from the data, so they carry no message text.
- It does not replace the fingerprint from
  [an exception groups by type, innermost frame and normalised
  message](an-exception-groups-by-type-frame-and-message.md). That decision
  stopped GlitchTip hashing these locals into the group. This one stops the
  process sending them. The fingerprint is still needed, because the per-call
  `request_id` in the message splits a group on its own.
