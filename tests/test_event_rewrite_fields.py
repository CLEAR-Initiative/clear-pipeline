"""`providers/event._rewrite_fields` and the grouping branches of
`_match_and_act` that use it. clear-api, the LLM and Redis are faked."""

from unittest.mock import MagicMock, patch

import pytest

from clear_pipeline.providers import event as ev


def m(mid, *, day=1, severity=3, casualties=None):
    return {"id": mid, "title": "Clash", "description": "details", "severity": severity,
            "casualties": casualties, "publishedAt": f"2026-09-{day:02d}T00:00:00Z",
            "source": {"name": "acled"}}


def rewrite(severity=4, population_displaced=1200, casualties=7, population_affected=100):
    return ev.EventRewrite(title="New title", description="New desc", severity=severity,
                           casualties=casualties, population_affected=population_affected,
                           population_displaced=population_displaced)


class FakeLLM:
    def __init__(self, fail=False):
        self.fail = fail

    def complete_structured(self, *, system, user, schema):
        if self.fail:
            raise RuntimeError("LLM down")
        return rewrite()


# ── _rewrite_fields ─────────────────────────────────────────────────────────


def test_every_member_severity_wins_over_the_rewrite():
    out = ev._rewrite_fields([m("a", severity=2), m("b", severity=4)], rewrite(severity=5), None)
    assert (out["severity"], out["rank"]) == (4, pytest.approx(0.8))


def test_rewrite_severity_used_when_a_member_lacks_one():
    out = ev._rewrite_fields([m("a", severity=None)], rewrite(severity=5), fallback_severity=2)
    assert out["severity"] == 5


def test_fallback_severity_used_without_a_rewrite_severity():
    assert ev._rewrite_fields([m("a", severity=None)], None, fallback_severity=2)["severity"] == 2
    assert ev._rewrite_fields([m("a", severity=None)], rewrite(severity=None), 2)["severity"] == 2


def test_no_members_returns_nothing():
    assert ev._rewrite_fields([], rewrite(), fallback_severity=2) == {
        "title": "New title", "description": "New desc",
        "casualties": 7, "populationAffected": "100", "populationDisplaced": "1200",
    }
    assert ev._rewrite_fields([], None, fallback_severity=2) == {}


def test_without_a_rewrite_no_text_or_displacement_and_no_nulls():
    out = ev._rewrite_fields([m("a", severity=None)], None, fallback_severity=None)
    assert out == {}


def test_rewrite_without_displacement_returns_it_as_null():
    out = ev._rewrite_fields([m("a")], rewrite(population_displaced=None), None)
    assert out["populationDisplaced"] is None


def test_rewrite_without_casualties_or_affected_returns_them_as_null():
    out = ev._rewrite_fields([m("a")], rewrite(casualties=None, population_affected=0), None)
    assert out["casualties"] is None and out["populationAffected"] is None


def test_connector_casualties_are_summed_and_win_over_the_rewrite():
    # Each ACLED / INSO row is its own recorded incident: their deaths add up.
    out = ev._rewrite_fields([m("a", casualties=10), m("b", casualties=5), m("c")], rewrite(casualties=99), None)
    assert out["casualties"] == 15


def test_connector_casualties_are_written_without_a_rewrite():
    assert ev._rewrite_fields([m("a", casualties=3)], None, None)["casualties"] == 3


def test_a_zero_connector_count_does_not_block_the_rewrite():
    assert ev._rewrite_fields([m("a", casualties=0)], rewrite(casualties=6), None)["casualties"] == 6


def test_rewrite_figures_map_to_the_event_fields():
    out = ev._rewrite_fields([m("a")], rewrite(casualties=3, population_affected=5000, population_displaced=800), None)
    assert (out["casualties"], out["populationAffected"], out["populationDisplaced"]) == (3, "5000", "800")


# ── _match_and_act (characterization) ───────────────────────────────────────


@pytest.fixture
def group():
    def _group(*, members, target=None, llm=None, all_members=None, stored_rank=0.2, stale=False):
        update_event = MagicMock(side_effect=lambda eid, data: {"id": eid, **data})
        create_event = MagicMock(side_effect=lambda data: {"id": "new", **data})
        stale_error = ev.ClearApiStaleMembers([{"message": "stale", "extensions": {"code": "STALE_EVENT_MEMBERS"}}])
        set_aggregates = MagicMock(side_effect=stale_error if stale else None)
        event_members = MagicMock(side_effect=lambda eid, first=None: members if first else (all_members or members))
        with (
            patch.object(ev, "_get_active_events", return_value=[target] if target else []),
            patch.object(ev, "_event_matches", return_value=True),
            patch.object(ev, "_open_by_event_date", side_effect=lambda events: events),
            patch.object(ev, "update_event", update_event),
            patch.object(ev, "create_event", create_event),
            patch.object(ev.graphql, "event_members", event_members),
            patch.object(ev.graphql, "set_event_aggregates", set_aggregates),
            patch.object(ev.graphql, "get_event_recompute_state", return_value={"rank": stored_rank}),
            patch.object(ev, "make_llm_provider", return_value=llm or FakeLLM()),
            patch.object(ev, "_redis", MagicMock()),
            # These tests are about the fields; the title's type label has its own tests.
            patch.object(ev, "apply_type_label", lambda title, level_3: title),
        ):
            ev._match_and_act(
                signal_id="s-new", signal_title="Clash", signal_description="details",
                classification=MagicMock(summary="details"), admin2_id="d1", level_2="conflict",
                glide_code="rc", ts="2026-09-03T00:00:00Z", location_name="El Fasher",
                primary=None,
            )
        return update_event, create_event, set_aggregates
    return _group


def target(**over):
    return {"id": "e1", "casualties": 5, "populationAffected": "50", "severity": 1, **over}


def test_add_branch_with_rewrite_writes_text_severity_displacement_and_merged_stats(group):
    members = [m("a", severity=2), m("b", severity=4)]
    update_event, _, set_aggregates = group(members=members, target=target())
    final = update_event.call_args_list[-1].args[1]
    assert (final["title"], final["description"]) == ("New title", "New desc")
    assert (final["severity"], final["rank"]) == (4, pytest.approx(0.8))
    eid, figures, sent = set_aggregates.call_args.args
    assert (eid, sent) == ("e1", members)
    assert figures == {"casualties": 7, "populationAffected": "100", "populationDisplaced": "1200",
                       "rank": pytest.approx(0.8)}


def test_add_branch_failed_rewrite_keeps_stored_text_and_displacement(group):
    update_event, _, set_aggregates = group(members=[m("a", severity=2)], target=target(), llm=FakeLLM(fail=True))
    final = update_event.call_args_list[-1].args[1]
    for key in ("title", "description", "casualties", "populationAffected", "populationDisplaced"):
        assert key not in final
    assert final["severity"] == 2  # every member has one, so no LLM needed
    set_aggregates.assert_not_called()


def test_add_branch_failed_rewrite_without_member_severity_leaves_severity_alone(group):
    update_event, _, _ = group(members=[m("a", severity=None)], target=target(), llm=FakeLLM(fail=True))
    final = update_event.call_args_list[-1].args[1]
    assert "severity" not in final and "rank" not in final


def _full_window(severity):
    return [m(f"s{i}", severity=severity) for i in range(ev.REWRITE_MEMBERS)]


def test_add_branch_full_window_keeps_a_higher_stored_severity(group):
    # The most severe member is older than the newest REWRITE_MEMBERS read.
    update_event, _, set_aggregates = group(members=_full_window(2), target=target(severity=5))
    final = update_event.call_args_list[-1].args[1]
    assert (final["severity"], final["rank"]) == (5, pytest.approx(1.0))
    assert set_aggregates.call_args.args[1]["rank"] == pytest.approx(1.0)


def test_add_branch_full_window_raises_a_lower_stored_severity(group):
    update_event, _, _ = group(members=_full_window(4), target=target(severity=2))
    final = update_event.call_args_list[-1].args[1]
    assert final["severity"] == 4


def test_add_branch_partial_window_ignores_the_stored_severity(group):
    # Every member was read: the max over them is exact, even if lower than stored
    # (a more severe member was retracted).
    update_event, _, _ = group(members=[m("a", severity=2)], target=target(severity=5))
    final = update_event.call_args_list[-1].args[1]
    assert final["severity"] == 2


def test_create_branch_with_rewrite(group):
    update_event, create_event, _ = group(members=[m("s-new", severity=None)])
    assert create_event.call_count == 1
    final = update_event.call_args.args[1]
    assert (final["title"], final["severity"], final["populationDisplaced"]) == ("New title", 4, "1200")


def test_create_branch_failed_rewrite_writes_no_displacement(group):
    # ADR-0010: no rewrite figure, no invented default.
    update_event, _, _ = group(members=[m("s-new", severity=None)], llm=FakeLLM(fail=True))
    assert all("populationDisplaced" not in c.args[1] for c in update_event.call_args_list)


# ── group_signal records the glide (signals.glideCode) ──────────────────────


def test_group_signal_records_its_glide_before_attaching():
    calls: list[str] = []
    set_glide = MagicMock(side_effect=lambda sid, glide: calls.append(f"glide:{sid}:{glide}"))
    act = MagicMock(side_effect=lambda **kw: calls.append("attach") or {"id": "e1"})
    classification = MagicMock(disaster_types=["ba"], type_level_1="conflict", type_level_2="battles",
                               relevance=0.9, summary="s")
    with (
        patch.object(ev.graphql, "set_signal_glide_code", set_glide),
        patch.object(ev, "resolve_signal_admin2", return_value=None),
        patch.object(ev, "_match_and_act", act),
    ):
        ev.group_signal("s1", "Clash", "details", None, classification, {"casualties": 3})
    assert calls == ["glide:s1:ba", "attach"]


def test_group_signal_glide_write_failure_fails_grouping():
    classification = MagicMock(disaster_types=["ba"], type_level_1="conflict", type_level_2="battles",
                               relevance=0.9, summary="s")
    act = MagicMock()
    with (
        patch.object(ev.graphql, "set_signal_glide_code", side_effect=RuntimeError("api down")),
        patch.object(ev, "_match_and_act", act),
        pytest.raises(RuntimeError),
    ):
        ev.group_signal("s1", "Clash", "details", None, classification, {"casualties": 3})
    act.assert_not_called()


# ── a signal joins: figures the rewrite does not give are cleared ───────────


class NoFigureLLM(FakeLLM):
    def complete_structured(self, *, system, user, schema):
        if self.fail:
            raise RuntimeError("LLM down")
        return rewrite(casualties=None, population_affected=None, population_displaced=None)


def test_add_branch_clears_stored_estimates_the_rewrite_does_not_give(group):
    # updateEvent ignores a null, so the clearing goes through setEventAggregates.
    update_event, _, set_aggregates = group(members=[m("a")], target=target(populationDisplaced="900"),
                                            llm=NoFigureLLM())
    figures = set_aggregates.call_args.args[1]
    assert (figures["casualties"], figures["populationAffected"], figures["populationDisplaced"]) == (None, None, None)
    final = update_event.call_args_list[-1].args[1]
    assert not {"casualties", "populationAffected", "populationDisplaced"} & final.keys()


def test_add_branch_keeps_connector_casualties_when_the_rewrite_gives_none(group):
    _, _, set_aggregates = group(members=[m("a", casualties=3)], target=target(), llm=NoFigureLLM())
    figures = set_aggregates.call_args.args[1]
    assert (figures["casualties"], figures["populationAffected"]) == (3, None)


def test_add_branch_failed_rewrite_keeps_the_stored_figures(group):
    update_event, _, set_aggregates = group(members=[m("a")], target=target(), llm=NoFigureLLM(fail=True))
    final = update_event.call_args_list[-1].args[1]
    for figure in ("casualties", "populationAffected", "populationDisplaced"):
        assert figure not in final
    set_aggregates.assert_not_called()


def test_add_branch_without_a_severity_sends_the_stored_rank(group):
    class NoSeverityLLM(NoFigureLLM):
        def complete_structured(self, *, system, user, schema):
            return rewrite(severity=None)

    update_event, _, set_aggregates = group(members=[m("a", severity=None)], target=target(),
                                            llm=NoSeverityLLM(), stored_rank=0.4)
    assert set_aggregates.call_args.args[1]["rank"] == 0.4
    assert "rank" not in update_event.call_args_list[-1].args[1]


def test_add_branch_with_a_full_window_sends_every_live_member(group):
    newest = [m(f"n{i}") for i in range(ev.REWRITE_MEMBERS)]
    every = [*newest, m("old")]
    _, _, set_aggregates = group(members=newest, all_members=every, target=target())
    assert set_aggregates.call_args.args[2] == every


def test_add_branch_stale_members_skip_the_figures_and_keep_the_rest(group):
    update_event, _, _ = group(members=[m("a")], target=target(), stale=True)
    assert update_event.call_args_list[-1].args[1]["title"] == "New title"
