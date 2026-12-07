---
status: staging
date: 2026-12-07
---

# Only a recent event of severity 4 or more gets an alert

The `alert` stage escalates an event only when its severity is at least 4 and
its latest signal is no older than `alert_max_signal_age_hours`. Both limits
are passed to `events_pending_alert`, so the query returns only events that
are recent and severe. Every event it returns gets a published alert.

Old events and backdated ones (old ACLED events replayed on ingest) are still
grouped into their event, but they never reach the alert stage. The
historical backlog is therefore never alerted.

The age limit defaults to 48 hours. Setting `alert_max_signal_age_hours` to
0 turns it off, per the `events_pending_alert` docstring (unverified in
clear-api), and the whole backlog would then be alerted.

There is no path that creates an archived alert for a stale event. Creating
an alert row, even an archived one, still fanned out emails.

Open question: the comment gives no reason for the value 4. Who set it?

Source: origin/dev `defs/signals/stages.py:110` and `stages.py:836-841`.
Applied at HEAD in `src/clear_pipeline/defs/signals/stages.py:83` and
`stages.py:624-628` (the query is `providers/clear_api.py:3688`, the
default is `signals/config.py:362`).
