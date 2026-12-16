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
- If the knowledge base refuses a text, or the embedding fails, `_context` puts
  the email in quarantine with `textPending` in its sidecar, and the run goes
  on. The Signals are still sent, the cursor moves, and `quarantine_empty` turns
  the run red.
- `_push` never releases a copy whose sidecar says `textPending`.
- On a replay, silver marks an email that has a text as `textPending`, and only
  `_context` clears the mark, once the text is stored. If `_context` crashes,
  a later run can send the Signals but cannot release the copy.
- On a replay, `_context` releases the copy once the text is stored and every
  incident of the email is already in clear-api. `_push` cannot do it, because
  it releases only the emails of the Signals it has just sent. A monthly report
  has none.

`_context` does not run after `_push`, because the blocking `quarantine_empty`
check on `_push` would skip it each time another email of the run is
quarantined.

A monthly report has no serial. Its id is its country, the day it was sent and
a hash of its subject. The same report sent twice on one day replaces itself,
and the reports of two months sent on one day are both kept.

Source: `src/clear_pipeline/defs/gx_pipeline/factory.py`
(`_hold_unstored_texts`, `_release_stored_texts`, `_push`);
`src/clear_pipeline/providers/inso.py` (`build_inso_signal_inputs`)
