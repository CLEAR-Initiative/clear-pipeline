import pytest

from clear_pipeline.defs.gx_pipeline.sources import (
    GX_SOURCES,
    IDMCGXSource,
    InsoGXSource,
    IOMDTMFlashAlertsGXSource,
    SudanWitnessGXSource,
    Supersedes,
    UpdatesContent,
)

SUPERSEDING = [
    (
        IDMCGXSource(),
        {
            "1": {"event_id": 7, "role": "Recommended figure", "created_at": "2026-01-01T00:00:00Z"},
            "2": {"event_id": 7, "role": "Triangulation", "created_at": "2026-01-02T00:00:00Z"},
        },
        {"2"},
    ),
    (
        InsoGXSource(),
        {
            "1": {"report": {"serial": "SD-12", "email_type": "REPORT"}},
            "2": {"report": {"serial": "SD-12-C", "email_type": "REPORT_CORRECTION"}},
        },
        {"1"},
    ),
]

UPDATING = [IDMCGXSource(), SudanWitnessGXSource(), IOMDTMFlashAlertsGXSource(), InsoGXSource()]

SIGNAL_INPUT = {
    "sourceId": "source-1",
    "externalId": "x:1",
    "contentHash": "h1",
    "rawData": {},
    "rawS3Key": "bronze/x/1.json",
}


def _inheritors(protocol: type) -> set[type]:
    return {type(source) for source in GX_SOURCES if protocol in type(source).__mro__}


@pytest.mark.parametrize("protocol", [Supersedes, UpdatesContent], ids=lambda p: p.__name__)
def test_the_factory_finds_a_hook_only_on_the_sources_that_inherit_it(protocol):
    for source in GX_SOURCES:
        assert isinstance(source, protocol) == (protocol in type(source).__mro__), type(source).__name__


def test_every_superseding_source_has_a_case():
    assert {type(source) for source, _, _ in SUPERSEDING} == _inheritors(Supersedes)


def test_every_content_updating_source_has_a_case():
    assert {type(source) for source in UPDATING} == _inheritors(UpdatesContent)


@pytest.mark.parametrize(("source", "rows", "retracted"), SUPERSEDING, ids=lambda v: type(v).__name__)
def test_a_source_groups_its_rows_and_names_the_ones_to_retract(source, rows, retracted):
    members = [source.group_member(external_id, raw) for external_id, raw in rows.items()]

    assert all(m is not None for m in members)
    assert len({m["groupKey"] for m in members}) == 1
    assert source.resolve_group(members) == retracted


@pytest.mark.parametrize("source", UPDATING, ids=lambda v: type(v).__name__)
def test_a_source_builds_a_content_update(source):
    update = source.content_update.build(SIGNAL_INPUT, retracted=True)

    assert update["externalId"] == "x:1"
    assert update["rawS3Key"] == "bronze/x/1.json"
    assert update["retracted"] is True
