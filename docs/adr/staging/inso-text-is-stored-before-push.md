---
status: staging
date: 2026-12-16
---

# INSO's analysis text goes to the knowledge base before push, and a failed write quarantines the email

An INSO email holds incidents and text. Each incident is an occurrence and
becomes a Signal. The Analysis and Advice text of a report, or the text of a
monthly report, is analysis only: one knowledge base record and no Signal.
Silver gives each row its route in the envelope, as ReliefWeb does, so the
router makes no Jev or LLM call. The route counts only when
`router_context_active` and `router_gate_active` are both on. With the gate
off, the text also becomes a Signal.

For ReliefWeb and Sudan Witness, `_context` is a leaf and a failed write is
only counted. A mailbox source cannot do that: its cursor moves at `_push`, and
the text would be lost. So for a source that can quarantine:

- `_push` depends on `_context`. If `_context` crashes, the cursor does not
  move and the email is read again.
- If a text is not stored, because the knowledge base refuses it, the embedding
  fails or the step skips it, `_context` puts the email in quarantine with
  `textPending` in its sidecar, and the run goes on. The Signals are still
  sent, the cursor moves, and `quarantine_empty` turns the run red.
- `_push` never releases a copy whose sidecar says `textPending`.
- On a replay, silver marks an email that has a text as `textPending`, and only
  `_context` clears the mark, once the text is stored. If `_context` crashes,
  a later run can send the Signals but cannot release the copy.
- Only `_push` releases a copy. It reads every copy in quarantine, not only
  those of the Signals it has just sent: a monthly report has no Signal, and a
  release that failed is done by the next run. A copy leaves when its text is
  stored and each of its incidents is in clear-api.
- With the gate on and the context switch off, a replayed email that has a text
  stays in quarantine, because its text has no destination.

`_context` does not run after `_push`, because the blocking `quarantine_empty`
check on `_push` would skip it each time another email of the run is
quarantined.

A monthly report has no serial. Its id is its country, the day it was sent and
a hash of its subject. The same report sent twice on one day replaces itself,
and the reports of two months sent on one day are both kept.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py`
(`_hold_unstored_texts`, `_clear_text_pending`,
`_release_quarantine`, `_push`);
`src/clear_pipeline/providers/inso.py` (`build_inso_signal_inputs`)
