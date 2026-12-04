"""Building taxonomy.json from Notion rows, and classifying the diff. Pure."""

import pytest

from clear_pipeline.defs.analysis import taxonomy_sync as tsync
from clear_pipeline.defs.analysis.taxonomy import node_key
from clear_pipeline.providers import notion

# ── Notion-shaped fixtures ──────────────────────────────────────────────────
# Shaped like the real API responses so the tests exercise the same property
# flattening the live sync does.


def _text(value: str) -> dict:
    return {"type": "rich_text", "rich_text": [{"plain_text": value}]}


def _title(value: str) -> dict:
    return {"type": "title", "title": [{"plain_text": value}]}


def _select(value: str) -> dict:
    return {"type": "select", "select": {"name": value}}


def _num(value: float) -> dict:
    return {"type": "number", "number": value}


def group_row(page_id, *, level, name, l1, task="Pillars 1D",
              definition="A definition.", question="A question?", order=1.0):
    """A row of the Level-1-and-2 database."""
    return {"id": page_id, "properties": {
        "Name": _title(name), "Level": _select(f"Level {level}"),
        "Level 1": _select(l1), "Task": _select(task),
        "Definition": _text(definition), "Analytical question": _text(question),
        "#": _num(order),
    }}


def item_row(page_id, *, name, l1, l2, task="Pillars 1D",
             definition="A definition.", question="A question?", order=1.0):
    """A row of the Level-3 database."""
    return {"id": page_id, "properties": {
        "Level 3": _title(name), "Level 1": _select(l1), "Level 2": _text(l2),
        "Task": _select(task), "Definition": _text(definition),
        "Analytical question": _text(question), "#": _num(order),
    }}


def minimal_rows():
    """One task, one L1, one L2, one L3 — a valid taxonomy."""
    return (
        [group_row("p1", level=1, name="Casualties", l1="Casualties"),
         group_row("p2", level=2, name="Dead", l1="Casualties")],
        [item_row("p3", name="Bereaved", l1="Casualties", l2="Dead")],
    )


def doc_from(rows_l1l2, rows_l3):
    return tsync.build_document(rows_l1l2, rows_l3, source={"what": "test"})


# ── the property reader ─────────────────────────────────────────────────────

def test_a_long_value_split_across_runs_is_joined_not_truncated():
    # Notion caps each run at 2000 chars, so a 14,899-char definition arrives
    # in several runs. Reading only the first would silently truncate it.
    prop = {"type": "rich_text", "rich_text": [
        {"plain_text": "a" * 2000}, {"plain_text": "b" * 500},
    ]}
    assert notion.plain_text(prop) == "a" * 2000 + "b" * 500


def test_an_absent_or_empty_property_reads_as_empty_string():
    assert notion.plain_text(None) == ""
    assert notion.plain_text({"type": "rich_text", "rich_text": []}) == ""
    assert notion.plain_text({"type": "select", "select": None}) == ""


def test_a_page_id_is_normalised_without_dashes():
    assert notion.page_id({"id": "4295043895cf-814e-b808cc0bc75cb682"}) == \
        "4295043895cf814eb808cc0bc75cb682"


# ── building the document ───────────────────────────────────────────────────

def test_a_minimal_taxonomy_builds_with_the_expected_shape_and_counts():
    doc = doc_from(*minimal_rows())
    assert doc["counts"] == {"tasks": 1, "l1": 1, "l2": 1, "l3": 1}
    assert doc["hierarchy"] == tsync.HIERARCHY
    assert [n["level"] for n in doc["nodes"]] == [1, 2, 3]


def test_a_node_record_carries_exactly_the_artifact_fields():
    # The artifact's schema must not change — no page id, no ordering column.
    doc = doc_from(*minimal_rows())
    assert list(doc["nodes"][0]) == [
        "task", "level", "name", "l1", "l2", "l3", "definition", "question",
    ]


def test_keys_are_derived_the_same_way_the_loader_derives_them():
    doc = doc_from(*minimal_rows())
    l3 = doc["nodes"][-1]
    assert node_key((l3["task"], l3["l1"], l3["l2"], l3["l3"])) == \
        "pillars_1d/casualties/dead/bereaved"


def test_an_l3_naming_a_level_2_that_does_not_exist_fails_and_names_the_row():
    rows_l1l2, _ = minimal_rows()
    orphan = [item_row("p9", name="Stray", l1="Casualties", l2="Nonexistent")]
    with pytest.raises(tsync.TaxonomySyncError) as exc:
        doc_from(rows_l1l2, orphan)
    assert "p9" in str(exc.value)
    assert "pillars_1d/casualties/nonexistent" in str(exc.value)


def test_an_l1_whose_name_disagrees_with_its_level_1_select_fails():
    with pytest.raises(tsync.TaxonomySyncError, match="they must match"):
        doc_from([group_row("p1", level=1, name="Casualties", l1="Context")], [])


def test_two_rows_with_the_same_path_fail_rather_than_silently_collapse():
    rows = [group_row("p1", level=1, name="Casualties", l1="Casualties"),
            group_row("p2", level=1, name="Casualties", l1="Casualties")]
    with pytest.raises(tsync.TaxonomySyncError, match="duplicate node key"):
        doc_from(rows, [])


def test_a_node_without_an_analytical_question_fails():
    rows = [group_row("p1", level=1, name="Casualties", l1="Casualties", question="  ")]
    with pytest.raises(tsync.TaxonomySyncError, match="analytical question"):
        doc_from(rows, [])


def test_a_node_without_a_definition_fails():
    rows = [group_row("p1", level=1, name="Casualties", l1="Casualties", definition="")]
    with pytest.raises(tsync.TaxonomySyncError, match="definition"):
        doc_from(rows, [])


def test_an_unknown_level_value_fails_rather_than_being_guessed():
    rows = [{"id": "p1", "properties": {
        "Name": _title("Casualties"), "Level": _select("Level 4"),
        "Level 1": _select("Casualties"), "Task": _select("Pillars 1D"),
        "Definition": _text("d"), "Analytical question": _text("q"),
    }}]
    with pytest.raises(tsync.TaxonomySyncError, match="expected one of"):
        doc_from(rows, [])


def test_no_rows_at_all_fails_instead_of_writing_an_empty_taxonomy():
    with pytest.raises(tsync.TaxonomySyncError, match="no taxonomy rows"):
        doc_from([], [])


# ── classifying the diff ────────────────────────────────────────────────────

def _nodes(rows_l1l2, rows_l3):
    return tsync.nodes_from_l1_l2(rows_l1l2) + tsync.nodes_from_l3(rows_l3)


def test_an_identical_taxonomy_reports_no_changes():
    rows = minimal_rows()
    diff = tsync.classify(doc_from(*rows), _nodes(*rows))
    assert diff.is_empty
    assert not diff.has_key_moves


def test_a_double_space_collapsing_is_whitespace_only_not_a_content_change():
    before = doc_from(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="One thing.  Another thing.")], [])
    after = _nodes(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="One thing. Another thing.")], [])
    diff = tsync.classify(before, after)
    assert len(diff.whitespace_only) == 1
    assert diff.changed == []
    assert diff.line_breaks_lost == []
    assert diff.is_cosmetic


def test_a_list_flattened_into_a_paragraph_is_reported_as_a_line_break_loss():
    # 566 of 566 newlines in the real artifact's definitions vanish this way,
    # across 40 L2 nodes — the same words, but no list structure left.
    before = doc_from(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="It can be:\n- a driver\n- a factor")], [])
    after = _nodes(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="It can be: - a driver - a factor")], [])
    diff = tsync.classify(before, after)
    assert len(diff.line_breaks_lost) == 1
    assert diff.whitespace_only == []
    assert diff.changed == []
    # Not cosmetic: losing list structure in an analyst prompt is a real loss.
    assert not diff.is_cosmetic


def test_a_partly_flattened_list_is_a_line_break_loss_not_whitespace():
    """The bug this guards: testing `"\\n" in old and "\\n" not in new` reads a
    list that lost SOME of its breaks as cosmetic, and the sync then writes the
    candidate without --allow-line-break-loss. Counted instead."""
    before = doc_from(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="It can be:\n- a driver\n- a factor\n- a trigger")], [])
    after = _nodes(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="It can be:\n- a driver - a factor - a trigger")], [])
    diff = tsync.classify(before, after)
    assert len(diff.line_breaks_lost) == 1
    assert diff.whitespace_only == []
    assert diff.changed == []
    assert not diff.is_cosmetic


def test_structure_ADDED_in_notion_is_not_reported_as_a_loss():
    """The counting fix must not fire in reverse: breaks gained in Notion are
    an improvement to the source of truth, not something to refuse."""
    before = doc_from(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="It can be: - a driver - a factor")], [])
    after = _nodes(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="It can be:\n- a driver\n- a factor")], [])
    diff = tsync.classify(before, after)
    assert diff.line_breaks_lost == []
    assert len(diff.whitespace_only) == 1
    assert diff.is_cosmetic


def test_a_reworded_definition_is_a_content_change():
    before = doc_from(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="One thing.")], [])
    after = _nodes(
        [group_row("p1", level=1, name="Casualties", l1="Casualties",
                   definition="Something else entirely.")], [])
    diff = tsync.classify(before, after)
    assert [(c.key, c.kind) for c in diff.changed] == \
        [("pillars_1d/casualties", "definition")]
    assert diff.whitespace_only == []


def test_a_rename_with_the_identity_sidecar_is_a_key_move_not_an_add_and_remove():
    before = doc_from(*minimal_rows())
    renamed_l1l2 = [group_row("p1", level=1, name="Casualties", l1="Casualties"),
                    group_row("p2", level=2, name="Deceased", l1="Casualties")]
    renamed_l3 = [item_row("p3", name="Bereaved", l1="Casualties", l2="Deceased")]
    nodes = _nodes(renamed_l1l2, renamed_l3)
    identity = {"p1": "pillars_1d/casualties",
                "p2": "pillars_1d/casualties/dead",
                "p3": "pillars_1d/casualties/dead/bereaved"}
    diff = tsync.classify(before, nodes, identity)
    assert sorted(diff.renamed) == [
        ("pillars_1d/casualties/dead", "pillars_1d/casualties/deceased"),
        ("pillars_1d/casualties/dead/bereaved",
         "pillars_1d/casualties/deceased/bereaved"),
    ]
    assert diff.has_key_moves
    assert diff.added == []
    assert diff.removed == []


def test_without_the_sidecar_a_rename_reads_as_an_add_and_a_remove():
    # Why the sidecar is written on every successful sync: with no prior
    # identity there is nothing tying the new key to the old one.
    before = doc_from(*minimal_rows())
    nodes = _nodes(
        [group_row("p1", level=1, name="Casualties", l1="Casualties"),
         group_row("p2", level=2, name="Deceased", l1="Casualties")],
        [item_row("p3", name="Bereaved", l1="Casualties", l2="Deceased")])
    diff = tsync.classify(before, nodes, identity=None)
    assert not diff.has_key_moves
    assert "pillars_1d/casualties/deceased" in diff.added
    assert "pillars_1d/casualties/dead" in diff.removed


def test_a_new_node_is_reported_as_added():
    before = doc_from(*minimal_rows())
    rows_l1l2, rows_l3 = minimal_rows()
    rows_l1l2.append(group_row("p4", level=2, name="Injured", l1="Casualties"))
    diff = tsync.classify(before, _nodes(rows_l1l2, rows_l3))
    assert diff.added == ["pillars_1d/casualties/injured"]
    assert diff.removed == []


def test_a_deleted_node_is_reported_as_removed():
    before = doc_from(*minimal_rows())
    diff = tsync.classify(before, _nodes(
        [group_row("p1", level=1, name="Casualties", l1="Casualties")], []))
    assert diff.removed == ["pillars_1d/casualties/dead",
                            "pillars_1d/casualties/dead/bereaved"]
    assert diff.added == []


def test_the_identity_map_pairs_every_page_with_its_key():
    assert tsync.identity_map(_nodes(*minimal_rows())) == {
        "p1": "pillars_1d/casualties",
        "p2": "pillars_1d/casualties/dead",
        "p3": "pillars_1d/casualties/dead/bereaved",
    }


# ── whitespace normalisation (shared with the line-break repair) ─────────────

def test_normalise_treats_newlines_double_spaces_and_tabs_alike():
    assert tsync.normalise("a:\n- b\n- c") == tsync.normalise("a: - b - c")
    assert tsync.normalise("one.  two") == tsync.normalise("one. two")
    assert tsync.normalise("  padded\t\n ") == "padded"


def test_normalise_still_separates_genuinely_different_wording():
    assert tsync.normalise("one thing") != tsync.normalise("another thing")
