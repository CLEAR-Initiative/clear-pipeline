"""The alert-email flush asset — the cadence behind clear-api's email batching.

clear-api's ``createAlert`` no longer sends alert email; it queues it, and this
asset is what sends. Two properties matter enough to pin:

* an undeployed clear-api must NOT fail the run every tick — the emails are
  durable, so waiting costs nothing and a failing run every 5 minutes is pure
  GlitchTip noise;
* the sensor must ship RUNNING, because with it stopped subscribers get no
  alert email at all.

See clear #1731 (48 alerts in 3.7s → 48 emails per matching subscriber).
"""

from unittest.mock import patch

import dagster as dg
import pytest

from clear_pipeline.providers.clear_api import ClearApiError
from clear_pipeline.defs.signals.stages import (
    alert_email_flush,
    alert_email_flush_sensor,
)

_COUNTS = {
    "recipients": 3,
    "individual": 2,
    "digested": 48,
    "digests": 1,
    "emails": 3,
    "failed": 0,
}


def _run(**patch_kwargs):
    with patch("clear_pipeline.defs.signals.stages.flush_alert_emails", **patch_kwargs) as m:
        result = alert_email_flush(dg.build_asset_context())
    return result, m


def test_reports_what_clear_api_sent():
    result, flush = _run(return_value=_COUNTS)
    flush.assert_called_once_with()
    assert result.metadata == _COUNTS


def test_passes_no_overrides_so_the_policy_lives_in_clear_api():
    # The threshold, window and caps are clear-api's ALERT_EMAIL_* env. The
    # pipeline supplies only the cadence — if it started passing its own
    # numbers there would be two places to change one policy.
    _, flush = _run(return_value=_COUNTS)
    assert flush.call_args.args == ()
    assert flush.call_args.kwargs == {}


def test_an_undeployed_clear_api_is_a_skip_not_a_failure():
    # clear-api raises ClearApiError on a schema mismatch, with the field name
    # in the message. Until the queue is deployed the emails simply stay queued.
    result, _ = _run(
        side_effect=ClearApiError(
            'clear-api schema mismatch — deployed? Cannot query field "flushAlertEmails"'
        )
    )
    assert result.metadata == {"skipped": "clear-api not deployed"}


@pytest.mark.parametrize(
    "message",
    [
        "HTTP 401 Unauthorized",
        "HTTP 403 Forbidden",
        "HTTP 429 Too Many Requests",
        # A schema mismatch about a DIFFERENT field is also not our skip.
        'clear-api schema mismatch — deployed? Cannot query field "somethingElse"',
    ],
)
def test_a_rejected_flush_fails_the_run_instead_of_reporting_success(message):
    # ClearApiError also covers auth and rate-limit errors. Reporting those as
    # "not deployed" would tell an operator the wrong thing and hide a flush
    # that a perfectly well deployed clear-api is refusing.
    with pytest.raises(ClearApiError):
        _run(side_effect=ClearApiError(message))


def test_a_truncated_mismatch_message_fails_loudly_rather_than_skipping():
    # The field name reaches us inside a truncated err_text. If it is cut off we
    # must fail, not guess — the predicate's failure mode is "page someone".
    with pytest.raises(ClearApiError):
        _run(side_effect=ClearApiError("clear-api schema mismatch — deployed? [{...tr"))


def test_a_quiet_window_is_a_clean_materialisation():
    empty = dict.fromkeys(_COUNTS, 0)
    result, _ = _run(return_value=empty)
    assert result.metadata == empty


def test_a_partial_failure_still_materialises_and_reports_the_count():
    # Per-recipient failures leave those emails queued for the next flush, so
    # the run is not a failure — but the count must be visible.
    counts = {**_COUNTS, "failed": 2}
    result, _ = _run(return_value=counts)
    assert result.metadata["failed"] == 2


def test_missing_keys_default_to_zero_rather_than_none():
    # Dagster metadata rejects None; an older clear-api returning a thinner
    # payload must not blow up the run.
    result, _ = _run(return_value={"emails": 1})
    assert result.metadata["emails"] == 1
    assert result.metadata["digests"] == 0


def test_the_flush_sensor_ships_running():
    # Not a style preference: nothing else sends alert email, so a STOPPED
    # default would mean subscribers silently receive none.
    assert alert_email_flush_sensor.default_status == dg.DefaultSensorStatus.RUNNING


def test_the_client_sends_the_camelCase_variables_clear_api_declares():
    # A typo in a GraphQL variable name is silent on this side — the server
    # just ignores it and applies its default — so pin the three names.
    from clear_pipeline.providers import clear_api

    with patch.object(
        clear_api, "_execute", return_value={"flushAlertEmails": _COUNTS}
    ) as ex:
        assert clear_api.flush_alert_emails(digest_threshold=5, window_minutes=30) == _COUNTS

    _, variables = ex.call_args.args
    assert variables == {
        "digestThreshold": 5,
        "windowMinutes": 30,
        "maxRecipients": None,
    }


def test_the_client_defaults_every_override_to_none():
    from clear_pipeline.providers import clear_api

    with patch.object(clear_api, "_execute", return_value={"flushAlertEmails": _COUNTS}) as ex:
        clear_api.flush_alert_emails()

    _, variables = ex.call_args.args
    assert set(variables.values()) == {None}
