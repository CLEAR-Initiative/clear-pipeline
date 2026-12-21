---
status: staging
date: 2026-12-21
---

# An exception groups by type, innermost frame and normalised message

GlitchTip opens one issue per *group*. #1526 gave Dagster log-line events a
fingerprint, so a job that fails every night keeps one issue per job and step.
It read the log record's `dagster_meta`, and an exception reported by the
Sentry SDK's excepthook carries none, so those kept GlitchTip's own grouping.

On prod `clear-dagster` on 21 Dec 2026 that was 90 of 246 unresolved issues:
45 `BadRequestError` and 46 `GraphQLErrors`, one per occurrence.

Two different things split them, and only finding both explains the fix.

The first is the message. It often ends in a per-call id, so the text is never
the same twice:

```
'request_id': 'req_011Ci54ZgMto828b5cjPcKxc'
'request_id': 'req_011Ci54ZpK8LYPcVoE9dtcaR'
```

The second is invisible in the message. The 46 `GraphQLErrors` events carry the
same exception type, the same message, the same three stack frames and the same
line numbers, and still land on 46 issues. The SDK ships each frame's local
variables and GlitchTip hashes them; the locals differ per call. A fix aimed
only at the message would have left this half untouched.

An explicit fingerprint replaces GlitchTip's hash outright, so it answers both.

## The decision

An exception event is fingerprinted on three parts: the raised exception's
type, the innermost stack frame as `filename:function`, and the message with
volatile ids removed.

The innermost frame is in the fingerprint so the same exception type raised
somewhere else stays a separate issue. Type and message alone would merge two
unrelated faults that happen to read alike.

`lineno` is **not** in the fingerprint. Including it would open a second issue
for the same failure as soon as somebody edited the file above it.

`_VOLATILE` gained `\b[a-z][a-z0-9]{1,9}_[A-Za-z0-9]{10,}\b` for vendor request
ids. The closing `\b` carries the weight: `_` is a word character, so the long
run has to end at a real boundary. That is what keeps an identifier such as
`idmc_push_quarantine_empty` intact, and a test pins it.

Replaying all 91 prod payloads through `exception_fingerprint` gives 4 groups:
one `BadRequestError`, and three `GraphQLErrors` that differ by GraphQL
operation and should stay apart.

Grouping restarts once when this ships: the issues open today keep their old
grouping, and the next occurrence of each family opens one new issue. #1526 did
the same when it reached prod on 4 Dec.

This does not resolve the issues already open. That stays on ticket 1766.
