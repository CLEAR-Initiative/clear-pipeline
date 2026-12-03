"""The per-node schema registry loader (ADR-0015). Pure."""

from clear_pipeline.defs.analysis import schema_registry as sr
from clear_pipeline.defs.analysis.output_schemas import ARCHETYPES, SeverityNeeds
from clear_pipeline.defs.analysis.taxonomy import get_taxonomy


def test_registry_has_one_entry_per_taxonomy_node():
    """One entry per node, whatever the size. `entry_for` falls back to
    `Described` for a key the registry lacks, so a gap here is silent at run
    time. The real taxonomy's 695 is asserted in test_artifacts_s3_live.py."""
    assert len(sr.registry()) == len(get_taxonomy())


def test_registry_keys_are_exactly_the_taxonomy_keys():
    """Counts alone would miss a renamed node, and the two are now separate
    artifacts in the S3 store that can be uploaded independently — so a stale
    registry beside a fresh taxonomy is a real possibility (clear #1806). Every
    node must resolve to a schema, and no entry may name a node that is gone.
    """
    nodes = {n.key for n in get_taxonomy()}
    entries = set(sr.registry())
    assert sorted(nodes - entries)[:5] == [], "taxonomy nodes with no schema entry"
    assert sorted(entries - nodes)[:5] == [], "schema entries for nodes that no longer exist"


def test_every_entry_resolves_to_a_real_archetype():
    for e in sr.registry().values():
        assert e.archetype in ARCHETYPES
        assert e.model in ARCHETYPES.values()


def test_v5_contract_nodes_are_pinned_to_their_paths():
    health = sr.entry_for("sectors/health")
    assert (health.archetype, health.v5_path, health.pinned) == ("SeverityNeeds", "sectors.health", True)
    assert sr.model_for("sectors/health") is SeverityNeeds

    sec = sr.entry_for("pillars_1d/context/security")
    assert sec.v5_path == "context_risks.security"
    assert sec.pinned is True


def test_unknown_key_falls_back_to_described_without_crashing():
    e = sr.entry_for("not/a/real/node")
    assert e.archetype == "Described"
    assert e.pinned is False
