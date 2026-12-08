"""The pipeline must not invent population/severity/end-date values — when a
figure is unknown it is left null rather than defaulted to a constant.
These lock in that behaviour for the pure resolver helpers in providers/event.py."""

from clear_pipeline.providers import event


class TestReportedCount:
    def test_null_when_no_figure(self):
        # No figure read from the text → None (was a hardcoded 1670 default for
        # displacement, and a per-event-type historical value for casualties and
        # people affected).
        assert event._reported_count(None) is None

    def test_null_when_zero_or_negative(self):
        assert event._reported_count(0) is None
        assert event._reported_count(-5) is None

    def test_passes_through_a_real_figure(self):
        assert event._reported_count(4200) == 4200


class TestEventSeverity:
    def test_null_when_signals_lack_severity_and_no_fallback(self):
        # A signal with null severity + no Claude fallback → event severity None
        # (no invented floor).
        assert event._compute_event_severity([{"severity": None}], None) is None

    def test_uses_claude_fallback_when_signal_severity_missing(self):
        assert event._compute_event_severity([{"severity": None}], 4) == 4

    def test_mean_when_all_signals_have_severity(self):
        assert event._compute_event_severity([{"severity": 4}, {"severity": 2}], None) == 3

    def test_averages_only_known_severities_ignoring_nulls(self):
        # Mixed: some signals have a severity, some are null. Null signals belong
        # to the event but are NOT counted in the mean (null = unknown, not low);
        # the Claude fallback is ignored because a known severity exists.
        assert event._compute_event_severity(
            [{"severity": 4}, {"severity": 2}, {"severity": None}], claude_fallback=1
        ) == 3

    def test_gdacs_red_survives_darfur24_null(self):
        # The #95 regression this fixes: a GDACS red alert (5) must not be thrown
        # away when a Darfur24 news signal (null severity) joins the same event.
        assert event._compute_event_severity(
            [{"severity": 5}, {"severity": None}], claude_fallback=2
        ) == 5
