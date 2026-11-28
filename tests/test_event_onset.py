"""Tests for event-onset (startedAt) extraction from signal text.

Locks the regex extractor's behavior: absolute + relative date phrasings
anchored to the signal timestamp, the plausibility window (no future onsets, no
long-past background mentions), earliest-wins, and the earliest_onset_iso helper
the pipeline uses to keep an event's onset at the earliest across its signals.
"""

from clear_pipeline.providers.signal import (
    earliest_onset_iso,
    extract_event_start_from_text,
)

_REF = "2026-03-20T12:00:00Z"  # reference "collected at" for relative phrases


class TestExtractEventStart:
    def test_iso_date(self):
        assert extract_event_start_from_text(
            "Floods began on 2026-03-10 across the region", reference_ts=_REF,
        ) == "2026-03-10"

    def test_days_ago_relative_to_reference(self):
        assert extract_event_start_from_text(
            "The quake struck 3 days ago", reference_ts=_REF,
        ) == "2026-03-17"

    def test_yesterday(self):
        assert extract_event_start_from_text("Clashes erupted yesterday", reference_ts=_REF) == "2026-03-19"

    def test_last_week(self):
        assert extract_event_start_from_text("Displacement started last week", reference_ts=_REF) == "2026-03-13"

    def test_day_month_year(self):
        assert extract_event_start_from_text(
            "Fighting since 3 March 2026 has displaced thousands", reference_ts=_REF,
        ) == "2026-03-03"

    def test_month_day_no_year_infers_reference_year(self):
        assert extract_event_start_from_text("Began March 3 in the capital", reference_ts=_REF) == "2026-03-03"

    def test_month_day_no_year_rolls_back_when_future(self):
        # ref is 2026-01-10; "December 20" with no year would be future in 2026 →
        # roll back to 2025-12-20 (21 days before the reference, in-window).
        assert extract_event_start_from_text(
            "Started December 20 after weeks of tension", reference_ts="2026-01-10T00:00:00Z",
        ) == "2025-12-20"

    def test_earliest_wins_across_multiple_mentions(self):
        assert extract_event_start_from_text(
            "Worsened yesterday, but the flooding began 5 days ago", reference_ts=_REF,
        ) == "2026-03-15"

    def test_future_date_dropped(self):
        # An onset can't post-date the report — a future ISO date is not an onset.
        assert extract_event_start_from_text("Planned for 2026-03-25", reference_ts=_REF) is None

    def test_background_mention_dropped(self):
        # Older than the lookback window → background context, not this onset.
        assert extract_event_start_from_text(
            "Rooted in the 2020-01-01 conflict", reference_ts=_REF,
        ) is None

    def test_no_date_returns_none(self):
        assert extract_event_start_from_text("Heavy rainfall reported in the area", reference_ts=_REF) is None

    def test_bare_month_year_not_misparsed_as_day(self):
        # "March 2026" is a month reference, not "March 20" — must not yield a day.
        assert extract_event_start_from_text("Conditions in March 2026 remain dire", reference_ts=_REF) is None

    def test_casualty_number_not_a_date(self):
        assert extract_event_start_from_text("At least 12 killed and 30 injured", reference_ts=_REF) is None

    def test_none_and_empty_texts(self):
        assert extract_event_start_from_text(None, "", reference_ts=_REF) is None


class TestEarliestOnsetIso:
    # Anchored like the real callers, which pass the signal's collection time:
    # the helper bounds every candidate for plausibility, so an unanchored call
    # measures against now and dates from a fixed _REF fall outside the window.
    def test_picks_earliest_ignoring_none(self):
        assert (
            earliest_onset_iso("2026-03-10", None, "2026-03-05", reference_ts=_REF)
            == "2026-03-05"
        )

    def test_all_none(self):
        assert earliest_onset_iso(None, None, reference_ts=_REF) is None

    def test_single_value(self):
        assert earliest_onset_iso(None, "2026-03-01", reference_ts=_REF) == "2026-03-01"

    def test_drops_a_candidate_older_than_the_lookback_window(self):
        # The 424-day onset of clear #1732: the LLM rewrite's start_date is not
        # bounded at its source, so this is the only place that can reject it.
        # The plausible candidate still wins rather than the call failing.
        assert (
            earliest_onset_iso("2026-03-18", "2025-01-01", reference_ts=_REF)
            == "2026-03-18"
        )

    def test_an_implausible_sole_candidate_leaves_the_onset_unset(self):
        # Better null than a date that would make a fresh event look ancient —
        # null means "unknown onset", which the alert gate treats as such.
        assert earliest_onset_iso("2025-01-01", reference_ts=_REF) is None

    def test_drops_a_future_candidate(self):
        # An onset cannot post-date the report of it.
        assert earliest_onset_iso("2026-03-25", reference_ts=_REF) is None

    def test_keeps_a_candidate_just_inside_the_window(self):
        # 180 days before _REF (2026-03-20) is 2025-09-21.
        assert earliest_onset_iso("2025-09-22", reference_ts=_REF) == "2025-09-22"

    def test_keeps_what_the_extractor_accepted_at_the_exact_boundary(self):
        # Round-trip: the extractor checks candidates as datetimes and renders
        # the winner with .date(), so the oldest date it can return re-reads as
        # MIDNIGHT — before a noon cutoff. Comparing that as a datetime
        # rejected a date the extractor had just accepted. These two functions
        # must agree, so the comparison is day-granular for a date-only value.
        extracted = extract_event_start_from_text(
            "Clashes began 180 days ago", reference_ts=_REF
        )
        assert extracted == "2025-09-21"
        assert earliest_onset_iso(extracted, reference_ts=_REF) == "2025-09-21"

    def test_still_drops_the_day_before_the_boundary(self):
        # Day granularity must not become "one free day either side".
        assert earliest_onset_iso("2025-09-20", reference_ts=_REF) is None

    def test_a_timestamp_is_still_compared_to_the_instant(self):
        # Only a DATE-ONLY value loses its time; a full timestamp says when,
        # and is held to it.
        assert earliest_onset_iso("2025-09-21T11:59:00Z", reference_ts=_REF) is None
        assert (
            earliest_onset_iso("2025-09-21T12:01:00Z", reference_ts=_REF)
            == "2025-09-21T12:01:00Z"
        )

    def test_an_onset_dated_today_is_kept(self):
        # Same day as the report, no time stated: plausible.
        assert earliest_onset_iso("2026-03-20", reference_ts=_REF) == "2026-03-20"

    def test_accepts_a_full_timestamp_as_well_as_a_date(self):
        # `events.startedAt` comes back from clear-api as an ISO timestamp,
        # and it is one of the candidates compared here.
        assert (
            earliest_onset_iso("2026-03-10T00:00:00.000Z", "2026-03-12", reference_ts=_REF)
            == "2026-03-10T00:00:00.000Z"
        )

    def test_keeps_an_unparseable_value_rather_than_dropping_it(self):
        # Defensive: some other path's shape must not vanish silently.
        assert earliest_onset_iso("not-a-date", reference_ts=_REF) == "not-a-date"

    def test_unanchored_calls_are_still_bounded(self):
        # The default reference is now, so a caller that forgets to anchor
        # still cannot write a decade-old onset.
        assert earliest_onset_iso("2015-01-01") is None
