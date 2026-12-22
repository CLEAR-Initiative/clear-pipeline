"""Smoke test for the generic bronze -> silver -> gold GX-gated factory
(defs/gx_pipeline/). Exercises the real Dagster wiring end to end — a fake
S3 + fake clear-api calls, one source registered via a throwaway
``GXSource``, so this catches asset-input wiring bugs (a mismatched
``ins=``/parameter name silently drops data — the exact class of bug this
guards against) that a pure-function unit test would miss.
"""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import dagster as dg
import pandas as pd
import pytest
import yaml

from clear_pipeline.defs.gx_pipeline.factory import build_gx_source_assets, gold_pool
from clear_pipeline.defs.run_limits import MAX_RUNTIME_TAG
from clear_pipeline.defs.gx_pipeline.sources import (
    GX_SOURCES,
    ACLEDGXSource,
    Darfur24GXSource,
    DataminrGXSource,
    GXSource,
    IDMCGXSource,
    Quarantined,
)
from clear_pipeline.providers import idmc
from clear_pipeline.providers.classify import SignalClassification
from clear_pipeline.providers.router import RoutingDecision

_OCCURRENCE = RoutingDecision(occurrence=True, analysis=False, decided_by="source_kind")
_ANALYSIS_ONLY = RoutingDecision(occurrence=False, analysis=True, decided_by="source_kind")
_BOTH = RoutingDecision(occurrence=True, analysis=True, decided_by="source_kind")


def test_registered_sources_conform_to_protocol():
    sources = {s.source: s for s in GX_SOURCES}
    assert sources.keys() == {
        "dataminr", "acled", "darfur24", "idmc", "sudan_witness", "iom_dtm_flash_alerts", "inso",
        "iom_dtm_newsletter", "reliefweb",
    }
    assert all(isinstance(s, GXSource) for s in sources.values())


def test_only_gx_only_jobs_are_polled():
    """gx-only sources need a trigger; the others share watermarks with the
    production poll and must not get one."""
    sensors = {
        s.source: [d for d in build_gx_source_assets(s) if isinstance(d, dg.SensorDefinition)]
        for s in GX_SOURCES
    }
    assert {src: len(v) for src, v in sensors.items()} == {
        "dataminr": 1, "acled": 1, "darfur24": 1, "idmc": 1, "sudan_witness": 1,
        "iom_dtm_flash_alerts": 1, "inso": 1, "iom_dtm_newsletter": 1,
        # reliefweb sets no poll_interval_minutes → no poll sensor → nothing
        # auto-runs on deploy; the dev-run validation materializes it by hand.
        "reliefweb": 0,
    }
    for src in ("idmc", "sudan_witness", "iom_dtm_flash_alerts"):
        (sensor,) = sensors[src]
        assert sensor.job_name == f"{src}_gx"
        assert sensor.default_status == dg.DefaultSensorStatus.RUNNING
    for src in ("inso", "iom_dtm_newsletter", "darfur24", "acled", "dataminr"):
        (sensor,) = sensors[src]
        assert sensor.job_name == f"{src}_gx"
        assert sensor.default_status == dg.DefaultSensorStatus.STOPPED


def test_reliefweb_gx_job_gets_the_heavy_document_runtime_cap():
    """ReliefWeb's gx run is a full document build (parse → classify → embed →
    KB write + signals), so it overrides the factory's 60 min signal-drain cap
    with the 6 h headroom the retiring weekly KB build had. The light signal
    sources keep the 60 min default."""
    def gx_job(source):
        name = f"{source.source}_gx"
        return next(d for d in build_gx_source_assets(source) if getattr(d, "name", None) == name)

    sources = {s.source: s for s in GX_SOURCES}
    assert gx_job(sources["reliefweb"]).tags[MAX_RUNTIME_TAG] == "21600"
    assert gx_job(DataminrGXSource()).tags[MAX_RUNTIME_TAG] == "3600"


def test_idmc_source_to_silver_input_is_pure_transform():
    """`to_silver_input` must never promote a geoparser candidate to an L4
    location (a clear-api write, forbidden before `_push`), like ACLEDGXSource."""
    with patch(
        "clear_pipeline.defs.gx_pipeline.sources.idmc.build_idmc_signal_input"
    ) as mock_build:
        IDMCGXSource().to_silver_input({"idu_id": "1"}, "source-1")
    mock_build.assert_called_once_with({"idu_id": "1"}, "source-1", promote=False)


def test_idmc_source_group_hooks_delegate_to_provider():
    with (
        patch("clear_pipeline.defs.gx_pipeline.sources.idmc.group_member") as mock_member,
        patch("clear_pipeline.defs.gx_pipeline.sources.idmc.resolve_group") as mock_resolve,
    ):
        mock_member.return_value = {"externalId": "1"}
        mock_resolve.return_value = {"1": "keep"}
        source = IDMCGXSource()
        assert source.group_member("1", {"event_id": "ev-1"}) == {"externalId": "1"}
        assert source.resolve_group([{"externalId": "1"}]) == {"1": "keep"}
    mock_member.assert_called_once_with("1", {"event_id": "ev-1"})
    mock_resolve.assert_called_once_with([{"externalId": "1"}])


def test_idmc_silver_lets_an_idu_without_an_event_id_through():
    source = IDMCGXSource()
    record = {"idu_id": "1", "event_id": None}

    assert source.quarantine_reason(record) is None
    assert source.parse(json.dumps(record).encode()) == record
    assert source.parse(json.dumps({**record, "event_id": 81000}).encode())["event_id"] == 81000


def _run_classify(source):
    classify = next(a for a in build_gx_source_assets(source)
                    if isinstance(a, dg.AssetsDefinition) and a.key.path[-1] == f"{source.source}_classify")
    silver = pd.DataFrame([{"externalId": "x1", "title": "Clashes", "description": "d", "severity": 3}])
    result = SignalClassification(disaster_types=["cv"], relevance=0.9, severity=3, summary="s")
    with patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal", return_value=result) as jev:
        out = classify(context=dg.build_asset_context(), silver_df=silver)
    return jev, out


def test_gx_classify_uses_classify_signal_for_every_source():
    for source in (IDMCGXSource(), FakeSource()):
        jev, out = _run_classify(source)
        assert jev.call_count == 1
        assert out["glideCode"].tolist() == ["cv"]


def test_only_idmc_source_defines_group_hooks():
    """Group hooks are optional, IDMC-only and outside the Protocol (`_reconcile`
    probes via getattr): other sources must not define them."""
    for source in (DataminrGXSource(), ACLEDGXSource(), Darfur24GXSource()):
        assert not hasattr(source, "group_member")
        assert not hasattr(source, "resolve_group")
    assert hasattr(IDMCGXSource(), "group_member")
    assert hasattr(IDMCGXSource(), "resolve_group")


class FakeS3:
    """In-memory S3 stand-in: just enough of the boto3 surface the factory
    calls (put_object/get_object/list via a paginator)."""

    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.modified: dict[str, datetime] = {}

    def put_object(self, Bucket, Key, Body, **_):
        self.objects[Key] = Body if isinstance(Body, bytes) else Body.encode("utf-8")
        self.modified[Key] = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=len(self.modified) + 1)

    def get_object(self, Bucket, Key):
        import io

        from botocore.exceptions import ClientError
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "Not Found"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def head_object(self, Bucket, Key):
        from botocore.exceptions import ClientError
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadObject")
        return {"LastModified": self.modified[Key]}

    def delete_object(self, Bucket, Key):
        self.objects.pop(Key, None)

    def copy_object(self, Bucket, Key, CopySource):
        self.put_object(Bucket, Key, self.objects[CopySource["Key"]])

    def get_paginator(self, _op_name):
        objects = self.objects
        self_ = self

        class _Paginator:
            def paginate(self, Bucket, Prefix):
                keys = [k for k in objects if k.startswith(Prefix)]
                yield {"Contents": [{"Key": k, "LastModified": self_.modified[k]} for k in keys]}

        return _Paginator()


class FakeSource:
    """Two synthetic records; second poll returns none (simulates drained)."""

    source = "fakesrc"
    id_prefix = "fakesrc:"

    def __init__(self):
        self._records = [
            {"id": "r1", "ts": "2026-09-01T00:00:00Z", "title": "Clash in Testville", "lat": 12.0, "lng": 30.0},
            {"id": "r2", "ts": "2026-09-01T01:00:00Z", "title": "Clash near Testville", "lat": 12.01, "lng": 30.01},
        ]
        self._polled = False
        self._watermark = None

    def poll(self, since):
        if self._polled:
            return []
        self._polled = True
        return self._records

    def external_id(self, record):
        return record["id"]

    def published_at(self, record):
        return record["ts"]

    def raw_bytes(self, record):
        import json
        return json.dumps(record).encode("utf-8")

    def parse(self, raw):
        import json
        return json.loads(raw)

    def api_source_id(self):
        return "source-fake-123"

    def last_synced(self):
        return self._watermark

    def set_watermark(self, ts):
        self._watermark = ts

    def mark_seen(self, external_id):
        pass

    def to_silver_input(self, record, source_id):
        return {
            "sourceId": source_id,
            "externalId": f"fakesrc:{record['id']}",
            "title": record["title"],
            "description": f"{record['title']} — details",
            "severity": 3,
            "casualties": 2,
            "lat": record["lat"],
            "lng": record["lng"],
            "publishedAt": record["ts"],
            # Same district for both records -> exercises the merge path
            # (both should land in the SAME gold event, not two isolated ones).
            "geoparsedData": {"display_name": "Testville, Test State, Testland"},
        }


class PartialSeverityFakeSource(FakeSource):
    """r1 has no source severity (e.g. Sudan Witness with no recorded harm)."""

    def to_silver_input(self, record, source_id):
        return {**super().to_silver_input(record, source_id), "severity": None if record["id"] == "r1" else 3}


def test_unknown_severity_stays_none_through_silver(tmp_path):
    """A batch mixing int and None severities must not become a float64 column:
    NaN fails SignalClassification and `_match` counts it as a known value."""
    defs_list = build_gx_source_assets(PartialSeverityFakeSource())
    assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
    upto_classify = [a for a in assets if any(k.to_user_string() in {
        "fakesrc_bronze", "fakesrc_silver", "fakesrc_reconcile", "fakesrc_classify"} for k in a.keys)]

    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=FakeS3()),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
        patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as mock_classify,
    ):
        mock_classify.return_value.relevance = 0.9
        mock_classify.return_value.type_level_2 = "conflict"
        mock_classify.return_value.disaster_types = ["cv"]
        assert dg.materialize(upto_classify).success

    severities = {c.kwargs["title"]: c.kwargs["source_severity"] for c in mock_classify.call_args_list}
    assert severities == {"Clash in Testville": None, "Clash near Testville": 3}


def test_gold_writers_share_a_single_flight_pool():
    """`_reconcile`'s whole-group read-modify-write needs one in-flight run per
    source. The pool sits on the assets (not the job) so ad-hoc subset runs
    queue too, and must be run-granular with a limit in the deployed config:
    `op` granularity would let two runs' reconcile/push steps interleave, and
    an unlimited pool is not enforced at all."""
    pools = {key.to_user_string(): d.op.pool for d in build_gx_source_assets(FakeSource())
             if isinstance(d, dg.AssetsDefinition) for key in d.keys}
    writers = {f"fakesrc_{n}" for n in ("reconcile", "gold", "push")}
    assert {k: v for k, v in pools.items() if k in writers} == dict.fromkeys(writers, gold_pool("fakesrc"))

    config = yaml.safe_load((Path(__file__).parents[1] / "deploy" / "dagster.yaml").read_text())
    assert config["concurrency"]["pools"] == {"granularity": "run", "default_limit": 1}
    assert config["run_monitoring"]["free_slots_after_run_end_seconds"] > 0, "a crashed run would hold the slot forever"


def _run_full_pipeline(tmp_path, route_fn, *, gate_active):
    """Materialize the whole gx chain for FakeSource with a fixed routing function
    and the given gate flag; return the signals pushed to clear-api."""
    fake_s3 = FakeS3()
    created = []

    def fake_create_signal(input_data):
        row = {**input_data, "id": f"sig-{len(created)}",
               "generalLocation": {"id": "loc-1", "level": 2, "ancestorIds": []}}
        created.append(row)
        return row

    # Enable the router for the test source (ROUTER_SOURCES defaults to sudan_witness
    # only); the DAG shape is captured at build time, so patch it around the build.
    with patch("clear_pipeline.defs.gx_pipeline.factory.ROUTER_SOURCES", frozenset({"fakesrc"})):
        defs_list = build_gx_source_assets(FakeSource())
    assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
    checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]
    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
        patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=fake_create_signal),
        patch("clear_pipeline.defs.gx_pipeline.factory.route", side_effect=route_fn),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.router_gate_active", gate_active),
        patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as mock_classify,
    ):
        mock_classify.return_value.relevance = 0.9
        mock_classify.return_value.type_level_2 = "conflict"
        mock_classify.return_value.disaster_types = ["cv"]
        result = dg.materialize(assets + checks)
    assert result.success
    return created


def test_router_gate_shadow_keeps_analysis_only_rows(tmp_path):
    # SHADOW (default): even an all-analysis-only routing leaves the event path
    # unchanged — both FakeSource records still materialize a Signal.
    created = _run_full_pipeline(tmp_path, lambda *a, **k: _ANALYSIS_ONLY, gate_active=False)
    assert len(created) == 2


def test_router_gate_active_is_a_noop_for_occurrence(tmp_path):
    # ACTIVE gate drops nothing when every item is an occurrence — unchanged.
    created = _run_full_pipeline(tmp_path, lambda *a, **k: _OCCURRENCE, gate_active=True)
    assert len(created) == 2


def test_router_gate_active_drops_analysis_only_rows(tmp_path):
    # ACTIVE: an analysis-only row (r1) is dropped before reconcile, so it produces
    # no Signal; the occurrence row (r2, "near Testville") still does.
    def _route_fn(rec, **_kw):
        return _OCCURRENCE if "near" in (rec.title or "") else _ANALYSIS_ONLY
    created = _run_full_pipeline(tmp_path, _route_fn, gate_active=True)
    assert len(created) == 1
    assert "near" in created[0]["title"]


def test_router_gate_active_skips_leftover_analysis_only_gold_row(tmp_path):
    """Cross-run safety (Greptile): a shadow run stores analysis-only rows in gold
    pending push; a later ACTIVE run's push must skip them (routeOccurrence=False) so
    they never become Signals — even though signals_to_sync scans the whole table,
    not the current batch, and the reconcile gate is batch-scoped."""
    fake_s3 = FakeS3()
    iceberg_warehouse = f"file://{tmp_path / 'warehouse'}"
    iceberg_catalog_uri = f"sqlite:///{tmp_path / 'catalog.db'}"
    created = []

    def fake_create_signal(input_data):
        row = {**input_data, "id": f"sig-{len(created)}",
               "generalLocation": {"id": "loc-1", "level": 2, "ancestorIds": []}}
        created.append(row)
        return row

    with patch("clear_pipeline.defs.gx_pipeline.factory.ROUTER_SOURCES", frozenset({"fakesrc"})):
        defs_list = build_gx_source_assets(FakeSource())
    assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
    upto_gold = [a for a in assets if any(k.to_user_string() in {
        f"fakesrc_{s}" for s in ("bronze", "silver", "route", "reconcile", "classify",
                                 "geo", "temporal", "match", "gold")} for k in a.keys)]
    push_only = [a for a in assets if any(k.to_user_string() == "fakesrc_push" for k in a.keys)]

    # Run 1 — SHADOW: store analysis-only rows in gold, pending (push not run here).
    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", iceberg_warehouse),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", iceberg_catalog_uri),
        patch("clear_pipeline.defs.gx_pipeline.factory.route", side_effect=lambda *a, **k: _ANALYSIS_ONLY),
        patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as mock_classify,
    ):
        mock_classify.return_value.relevance = 0.9
        mock_classify.return_value.type_level_2 = "conflict"
        mock_classify.return_value.disaster_types = ["cv"]
        assert dg.materialize(upto_gold).success

    # Run 2 — ACTIVE: push the same gold table. The analysis-only leftovers must be
    # skipped, so no Signal is created.
    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", iceberg_warehouse),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", iceberg_catalog_uri),
        patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=fake_create_signal),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.router_gate_active", True),
    ):
        assert dg.materialize(push_only).success

    assert created == []


def test_router_scoped_per_source():
    from clear_pipeline.defs.gx_pipeline.factory import ROUTER_SOURCES
    # Rollout scope: sudan_witness on, iom_dtm_flash_alerts deliberately excluded
    # (displacement flows still in development there).
    assert "sudan_witness" in ROUTER_SOURCES
    assert "iom_dtm_flash_alerts" not in ROUTER_SOURCES

    def _route_keys(enabled):
        ctx = patch("clear_pipeline.defs.gx_pipeline.factory.ROUTER_SOURCES", frozenset(enabled))
        with ctx:
            return {k.to_user_string() for d in build_gx_source_assets(FakeSource())
                    if isinstance(d, dg.AssetsDefinition) for k in d.keys}

    # Not enabled → no _route asset; reconcile reads silver directly.
    assert "fakesrc_route" not in _route_keys(set())
    # Enabled → the _route asset appears in the DAG.
    assert "fakesrc_route" in _route_keys({"fakesrc"})


def test_context_asset_scoped_per_source():
    # The context branch exists only for ROUTER_SOURCES, alongside _route.
    def _keys(enabled):
        with patch("clear_pipeline.defs.gx_pipeline.factory.ROUTER_SOURCES", frozenset(enabled)):
            return {k.to_user_string() for d in build_gx_source_assets(FakeSource())
                    if isinstance(d, dg.AssetsDefinition) for k in d.keys}

    assert "fakesrc_context" not in _keys(set())
    assert "fakesrc_context" in _keys({"fakesrc"})


class _FakeEmbedder:
    provider_name = "fake-provider"
    model = "fake-model"

    def embed(self, texts, *, input_type="document"):
        from types import SimpleNamespace
        return [SimpleNamespace(embedding=[0.1, 0.2, 0.3]) for _ in texts]


def _run_with_context(tmp_path, route_fn, *, context_active, gate_active=False):
    """Materialize the whole gx chain (including `_context`) for FakeSource with a
    fixed routing function. Returns (signals_created, kb_upserts): the clear-api
    Signals the event branch pushed, and the knowledgebase upserts the context
    branch made (kwargs per call)."""
    fake_s3 = FakeS3()
    created = []
    kb_upserts = []

    def fake_create_signal(input_data):
        row = {**input_data, "id": f"sig-{len(created)}",
               "generalLocation": {"id": "loc-1", "level": 2, "ancestorIds": []}}
        created.append(row)
        return row

    def fake_upsert(**kwargs):
        kb_upserts.append(kwargs)
        return {"reportId": kwargs["report_id"], "chunksDeleted": 0,
                "chunksInserted": len(kwargs["chunks"])}

    with patch("clear_pipeline.defs.gx_pipeline.factory.ROUTER_SOURCES", frozenset({"fakesrc"})):
        defs_list = build_gx_source_assets(FakeSource())
    assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
    checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]
    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
        patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=fake_create_signal),
        patch("clear_pipeline.defs.gx_pipeline.factory.route", side_effect=route_fn),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.router_gate_active", gate_active),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.router_context_active", context_active),
        patch("clear_pipeline.providers.embedding.make_embedding_provider", return_value=_FakeEmbedder()),
        patch("clear_pipeline.providers.clear_api.upsert_knowledgebase_chunks", side_effect=fake_upsert),
        # Geocoder off in tests (coord→location is unit-tested in test_router_context).
        patch("clear_pipeline.providers.nominatim.reverse", return_value=None),
        patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as mock_classify,
    ):
        mock_classify.return_value.relevance = 0.9
        mock_classify.return_value.type_level_2 = "conflict"
        mock_classify.return_value.disaster_types = ["cv"]
        result = dg.materialize(assets + checks)
    assert result.success
    return created, kb_upserts


def test_router_context_shadow_writes_nothing(tmp_path):
    # SHADOW (default): analysis rows are counted but never embedded/upserted.
    created, kb_upserts = _run_with_context(
        tmp_path, lambda *a, **k: _ANALYSIS_ONLY, context_active=False,
    )
    assert kb_upserts == []
    # Event branch unaffected (gate shadow): both records still become Signals.
    assert len(created) == 2


def test_router_context_active_ingests_analysis_rows(tmp_path):
    # ACTIVE: every analysis-labelled row is ingested into the knowledgebase.
    created, kb_upserts = _run_with_context(
        tmp_path, lambda *a, **k: _ANALYSIS_ONLY, context_active=True,
    )
    assert len(kb_upserts) == 2
    assert all(u["report_id"].startswith("fakesrc:") for u in kb_upserts)
    # event_type is extracted BEFORE the router now (C-1445 slice 4), so the context
    # chunk carries it — not the empty list it would be if classify ran downstream.
    assert all(u["chunks"][0]["eventTypes"] == ["conflict"] for u in kb_upserts)
    # Gate still shadow, so the event branch is untouched.
    assert len(created) == 2


def test_router_context_both_is_context_only_gated_from_events(tmp_path):
    created, kb_upserts = _run_with_context(
        tmp_path, lambda *a, **k: _BOTH, context_active=True, gate_active=True,
    )
    assert len(created) == 0
    assert len(kb_upserts) == 2


def test_router_context_only_analysis_rows_ingested(tmp_path):
    # Mixed routing with both flags ACTIVE: occurrence-only rows go to events only,
    # analysis-only rows go to context only — a clean complementary split.
    def _route_fn(rec, **_kw):
        return _OCCURRENCE if "near" in (rec.title or "") else _ANALYSIS_ONLY

    created, kb_upserts = _run_with_context(
        tmp_path, _route_fn, context_active=True, gate_active=True,
    )
    # Event branch: only the occurrence ("near Testville").
    assert len(created) == 1
    assert "near" in created[0]["title"]
    # Context branch: only the analysis-only row ("Clash in Testville", no "near").
    assert len(kb_upserts) == 1
    assert "near" not in kb_upserts[0]["report_title"]


def test_gx_pipeline_end_to_end(tmp_path):
    fake_s3 = FakeS3()
    iceberg_warehouse = f"file://{tmp_path / 'warehouse'}"
    iceberg_catalog_uri = f"sqlite:///{tmp_path / 'catalog.db'}"
    created_signals = []

    def fake_create_signal(input_data):
        row = {**input_data, "id": f"sig-{len(created_signals)}", "generalLocation": {"id": "loc-1", "level": 2, "ancestorIds": []}}
        created_signals.append(row)
        return row

    defs_list = build_gx_source_assets(FakeSource())
    assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
    checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]

    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", iceberg_warehouse),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", iceberg_catalog_uri),
        patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=fake_create_signal),
        patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as mock_classify,
    ):
        mock_classify.return_value.relevance = 0.9
        mock_classify.return_value.type_level_2 = "conflict"
        mock_classify.return_value.disaster_types = ["cv"]

        result = dg.materialize(assets + checks)

    assert result.success

    # Both records went through bronze -> silver -> ... -> gold and pushed.
    # Gold signals is Iceberg (§6, Type-1) — inspect the table directly.
    from clear_pipeline.defs.gx_pipeline import iceberg_signals
    with (
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", iceberg_warehouse),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", iceberg_catalog_uri),
    ):
        signals_table = iceberg_signals.get_signals_table("fakesrc")
        all_signals = signals_table.scan().to_pandas()
        assert len(all_signals) == 2
        assert all_signals["pushedAt"].notna().all(), "every gold row should be stamped pushed"

    # One createSignal per record; event push is stubbed (iceberg_events.py) —
    # no createEvent/escalate_to_alert call exists on factory to even patch.
    assert len(created_signals) == 2

    # Gold events persistence is stubbed — nothing is ever written.
    from clear_pipeline.defs.gx_pipeline import iceberg_events
    assert iceberg_events.get_events_table("fakesrc") is None
    assert iceberg_events.current_events_df(None).empty

    # A second run against the SAME (now-pushed) rows should push nothing new.
    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", iceberg_warehouse),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", iceberg_catalog_uri),
        patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=fake_create_signal),
    ):
        push_asset = next(a for a in assets if "fakesrc_push" in [k.to_user_string() for k in a.keys])
        second_result = dg.materialize([push_asset], selection=[push_asset])
        assert second_result.success
    assert len(created_signals) == 2, "second push run must not re-push already-pushed rows"


# ══════════════════════════════════════════════════════════════════════════
# Supersession groups (`<source>_reconcile`). The verdict is computed over
# batch ∪ gold, so a row superseded by a later poll is still caught; most of
# these tests exercise that round-trip through the gold table.
# ══════════════════════════════════════════════════════════════════════════


def _group_record(rec_id, event_id, role, created_at):
    """A record shaped like a parsed IDU row — the fields idmc.group_member
    reads (`event_id`/`role`/`created_at`) plus what FakeSource needs."""
    return {
        "id": rec_id, "ts": created_at, "title": f"Displacement {rec_id}",
        "lat": 12.0, "lng": 30.0,
        "event_id": event_id, "role": role, "created_at": created_at,
    }


class GroupingFakeSource(FakeSource):
    """A source whose rows compete in an `event_id` group, like IDMC. Uses the
    real providers/idmc.py rules: failures come from how rules, gold round-trip
    and wiring combine. Each `poll` returns the next batch."""

    def __init__(self, batches):
        self._batches = list(batches)
        self._poll_count = 0
        self._watermark = None

    def poll(self, since):
        if self._poll_count >= len(self._batches):
            return []
        batch = self._batches[self._poll_count]
        self._poll_count += 1
        return batch

    def to_silver_input(self, record, source_id):
        data = super().to_silver_input(record, source_id)
        # Where build_idmc_signal_input puts the verbatim row; read back from gold.
        data["rawData"] = record
        return data

    def group_member(self, external_id, raw_data):
        return idmc.group_member(external_id, raw_data)

    def resolve_group(self, members):
        return idmc.resolve_group(members)


def _run_gx(assets, checks, fake_s3, warehouse, catalog_uri, create_signal):
    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", warehouse),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", catalog_uri),
        patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=create_signal),
        patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as mock_classify,
    ):
        mock_classify.return_value.relevance = 0.9
        mock_classify.return_value.type_level_2 = "conflict"
        mock_classify.return_value.disaster_types = ["cv"]
        result = dg.materialize(assets + checks)
    assert result.success
    return result


def _gold_rows(warehouse, catalog_uri, source="fakesrc"):
    """Gold rows by externalId, read from Iceberg. pandas NaN is normalized to
    None, as iceberg_signals' reader does, so `is None` assertions hold."""
    import pandas as pd

    from clear_pipeline.defs.gx_pipeline import iceberg_signals
    with (
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", warehouse),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", catalog_uri),
    ):
        table = iceberg_signals.get_signals_table(source)
        return {
            row["externalId"]: {k: (None if pd.isna(v) else v) for k, v in row.items()}
            for row in table.scan().to_pandas().to_dict("records")
        }


def _gold_role(gold_row: dict) -> str | None:
    """The role in a gold row's stored rawData: what a later poll's
    `group_member` reads for this row when it is not re-sent."""
    signal_input = json.loads(gold_row["signalInputJson"]) if gold_row.get("signalInputJson") else {}
    return (signal_input.get("rawData") or {}).get("role")


class _GroupHarness:
    """Builds the assets once; successive polls share one S3 + Iceberg
    warehouse, so gold persists between runs as in production."""

    def __init__(self, tmp_path, batches):
        self.warehouse = f"file://{tmp_path / 'warehouse'}"
        self.catalog_uri = f"sqlite:///{tmp_path / 'catalog.db'}"
        self.s3 = FakeS3()
        self.created = []
        defs_list = build_gx_source_assets(GroupingFakeSource(batches))
        self.assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
        self.checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]

    def _create_signal(self, input_data):
        row = {**input_data, "id": f"sig-{len(self.created)}",
               "generalLocation": {"id": "loc-1", "level": 2, "ancestorIds": []}}
        self.created.append(row)
        return row

    def poll(self):
        _run_gx(self.assets, self.checks, self.s3, self.warehouse,
                self.catalog_uri, self._create_signal)

    @property
    def gold(self):
        return _gold_rows(self.warehouse, self.catalog_uri)

    @property
    def created_ids(self):
        return [row["externalId"] for row in self.created]


def test_reconcile_retracts_a_gold_row_superseded_by_a_later_poll(tmp_path):
    """A Triangulation row is pushed alone; the Recommended figure superseding
    it arrives in the next poll's batch of one. Reconcile must read t1 back
    from gold to see the group at all."""
    harness = _GroupHarness(tmp_path, batches=[
        [_group_record("t1", "ev-1", "Triangulation", "2026-09-01T00:00:00Z")],
        [_group_record("r1", "ev-1", "Recommended figure", "2026-09-02T00:00:00Z")],
    ])

    harness.poll()
    assert harness.created_ids == ["fakesrc:t1"]
    assert harness.gold["t1"]["retracted"] is False
    assert harness.gold["t1"]["groupKey"] == "idmc:eventId:ev-1", "gold must record the group to be findable later"

    harness.poll()

    gold = harness.gold
    assert gold["t1"]["retracted"] is True, "superseded by the Recommended figure from the second poll"
    assert gold["r1"]["retracted"] is False
    # The retraction is a gold-state change, not a re-push: t1 keeps the
    # pushedAt from poll 1 and is never sent to clear-api twice.
    assert harness.created_ids == ["fakesrc:t1", "fakesrc:r1"]


def test_reconcile_never_creates_a_signal_superseded_by_existing_gold(tmp_path):
    """A row superseded on arrival makes ZERO clear-api calls: create-then-retract
    would leave a live `status=NEW` row in between, which the drain picks up."""
    harness = _GroupHarness(tmp_path, batches=[
        [_group_record("r1", "ev-1", "Recommended figure", "2026-09-01T00:00:00Z")],
        [_group_record("t1", "ev-1", "Triangulation", "2026-09-02T00:00:00Z")],
    ])

    harness.poll()
    harness.poll()

    assert harness.created_ids == ["fakesrc:r1"], "t1 was superseded on arrival — never created"
    assert "t1" not in harness.gold, "a row that never reached clear-api needs no gold tombstone"
    assert harness.gold["r1"]["retracted"] is False


def test_reconcile_brings_a_retracted_row_back_when_the_verdict_reverses(tmp_path):
    """Retraction is reversible: revising r1 to Triangulation makes the group
    all-Triangulation, so t1 (more recent) lives again. Reconcile must read
    already-retracted rows and write both directions."""
    harness = _GroupHarness(tmp_path, batches=[
        [_group_record("t1", "ev-1", "Triangulation", "2026-09-05T00:00:00Z")],
        [_group_record("r1", "ev-1", "Recommended figure", "2026-09-02T00:00:00Z")],
        # Same row id as poll 2, revised role — the batch copy must win over
        # the stale gold copy, or the group is resolved on an outdated role.
        [_group_record("r1", "ev-1", "Triangulation", "2026-09-02T00:00:00Z")],
    ])

    harness.poll()
    harness.poll()
    assert harness.gold["t1"]["retracted"] is True

    harness.poll()

    gold = harness.gold
    assert gold["t1"]["retracted"] is False, "verdict reversed — t1 is the most recent Triangulation"
    assert gold["r1"]["retracted"] is True
    # r1 is RETRACT, so it skips `_gold`'s overwrite: reconcile must refresh its
    # stored content, or gold keeps poll 2's role under the new verdict.
    assert _gold_role(gold["r1"]) == "Triangulation", \
        "gold's stored content must match what resolve_group actually used, not freeze at the last poll r1 was kept"
    # Neither reversal re-pushes: both rows were already created once.
    assert harness.created_ids == ["fakesrc:t1", "fakesrc:r1"]


def test_reconcile_uses_refreshed_content_on_a_later_poll_that_omits_the_row(tmp_path):
    """r1 is revised in poll 3 and never resent. Poll 4 revisits the group via
    t1 and must use r1's refreshed stored role, not poll 2's "Recommended
    figure", or it would wrongly retract t1."""
    harness = _GroupHarness(tmp_path, batches=[
        [_group_record("t1", "ev-1", "Triangulation", "2026-09-05T00:00:00Z")],
        [_group_record("r1", "ev-1", "Recommended figure", "2026-09-02T00:00:00Z")],
        [_group_record("r1", "ev-1", "Triangulation", "2026-09-02T00:00:00Z")],
        # Poll 4: only t1; an unchanged r1 is not resent.
        [_group_record("t1", "ev-1", "Triangulation", "2026-09-05T00:00:00Z")],
    ])

    for _ in range(4):
        harness.poll()

    gold = harness.gold
    assert gold["t1"]["retracted"] is False, \
        "t1 is still the more recent of an all-Triangulation group — nothing should have changed"
    assert gold["r1"]["retracted"] is True
    assert harness.created_ids == ["fakesrc:t1", "fakesrc:r1"], "no re-push on either poll 3 or poll 4"


def test_reconcile_resolves_a_group_delivered_within_one_poll(tmp_path):
    """Both rows in one poll: both get a silver blob (reconcile runs after
    silver); only the survivor reaches gold and push."""
    harness = _GroupHarness(tmp_path, batches=[[
        _group_record("r1", "ev-1", "Recommended figure", "2026-09-01T00:00:00Z"),
        _group_record("t1", "ev-1", "Triangulation", "2026-09-01T01:00:00Z"),
    ]])

    harness.poll()

    silver_keys = [k for k in harness.s3.objects if "silver" in k]
    assert any("r1" in k for k in silver_keys)
    assert any("t1" in k for k in silver_keys), "silver keeps every role; reconcile decides supersession"
    assert harness.created_ids == ["fakesrc:r1"]
    assert "t1" not in harness.gold


def test_reconcile_leaves_ungrouped_rows_alone(tmp_path):
    """A row with no `event_id` is a group of one: nothing can supersede it,
    and it must not be swept up by another group's verdict."""
    harness = _GroupHarness(tmp_path, batches=[[
        _group_record("r1", "ev-1", "Recommended figure", "2026-09-01T00:00:00Z"),
        _group_record("t1", "ev-1", "Triangulation", "2026-09-01T01:00:00Z"),
        _group_record("solo", None, "Triangulation", "2026-09-01T02:00:00Z"),
    ]])

    harness.poll()

    assert sorted(harness.created_ids) == ["fakesrc:r1", "fakesrc:solo"]
    assert harness.gold["solo"]["groupKey"] is None
    assert harness.gold["solo"]["retracted"] is False


def test_reconcile_retries_from_a_fresh_read_after_a_concurrent_gold_write(tmp_path):
    """Iceberg rejects `_reconcile`'s commit when another run wrote the group after its read;
    the retry reads gold again, so the other run's write survives and the retraction lands."""
    from clear_pipeline.defs.gx_pipeline import iceberg_signals

    with patch(
        "clear_pipeline.defs.gx_pipeline.factory.GX_RETRY_POLICY", dg.RetryPolicy(max_retries=2, delay=0)
    ):
        harness = _GroupHarness(tmp_path, batches=[
            [_group_record("t1", "ev-1", "Triangulation", "2026-09-01T00:00:00Z")],
            [_group_record("r1", "ev-1", "Recommended figure", "2026-09-02T00:00:00Z")],
        ])
    harness.poll()

    real_read = iceberg_signals.signals_in_groups

    def read_then_concurrent_write(table, group_keys):
        rows = real_read(table, group_keys)
        other_run = iceberg_signals.get_signals_table("fakesrc")
        concurrent = {**next(r for r in rows if r["externalId"] == "t1"), "eventId": "ev-concurrent"}
        iceberg_signals.upsert_signals(other_run, [concurrent])
        return rows

    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=harness.s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", harness.warehouse),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", harness.catalog_uri),
        patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=harness._create_signal),
        patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as mock_classify,
        patch.object(iceberg_signals, "signals_in_groups", side_effect=read_then_concurrent_write),
    ):
        # classify runs before reconcile now (C-1445 slice 4), so its output is
        # materialized (pickled) even on a run that fails at reconcile — give the
        # mock picklable field values instead of bare Mocks.
        mock_classify.return_value.relevance = 0.9
        mock_classify.return_value.type_level_2 = "conflict"
        mock_classify.return_value.disaster_types = ["cv"]
        result = dg.materialize(harness.assets + harness.checks, raise_on_error=False)

    retries = {e.step_key: e.event_specific_data.error.cause.cls_name
               for e in result.all_events if e.event_type_value == "STEP_UP_FOR_RETRY"}
    assert retries == {"fakesrc_reconcile": "ValidationException"}, "the stale reconcile commit must be rejected"
    assert result.success
    gold = harness.gold
    assert gold["t1"]["eventId"] == "ev-concurrent", "the concurrent write survives"
    assert gold["t1"]["retracted"] is True, "the retry's retraction lands"
    assert gold["r1"]["retracted"] is False


class DupSource(FakeSource):
    """Like FakeSource but `poll` keeps returning the same 2 records every
    call, unconditionally — simulates a feed with no dedup (G2), so a
    second full run re-processes already-pushed externalIds through gold."""

    def poll(self, since):
        return self._records


def test_gx_pipeline_rerun_does_not_repush_already_pushed_signal(tmp_path):
    """G1 regression: `_match` always emits `pushedAt: None` for a record
    it processes, so a signal that re-enters gold on a later run (e.g. a
    source without dedup re-delivering it) must keep the `pushedAt` its
    first run set — not have it reset to NULL by the Type-1 upsert and
    get pushed to clear-api again."""
    fake_s3 = FakeS3()
    iceberg_warehouse = f"file://{tmp_path / 'warehouse'}"
    iceberg_catalog_uri = f"sqlite:///{tmp_path / 'catalog.db'}"
    created_signals = []

    def fake_create_signal(input_data):
        row = {**input_data, "id": f"sig-{len(created_signals)}", "generalLocation": {"id": "loc-1", "level": 2, "ancestorIds": []}}
        created_signals.append(row)
        return row

    defs_list = build_gx_source_assets(DupSource())
    assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
    checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]

    def _run():
        with (
            patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3),
            patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", iceberg_warehouse),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", iceberg_catalog_uri),
            patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=fake_create_signal),
            patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as mock_classify,
        ):
            mock_classify.return_value.relevance = 0.9
            mock_classify.return_value.type_level_2 = "conflict"
            mock_classify.return_value.disaster_types = ["cv"]
            return dg.materialize(assets + checks)

    first = _run()
    assert first.success
    assert len(created_signals) == 2

    second = _run()
    assert second.success
    assert len(created_signals) == 2, "second full run must not re-push already-pushed signals"


def test_iceberg_events_stubbed():
    """Gold events (SCD2) persistence is paused pending the clear-api sync
    decision — see iceberg_events.py's module docstring. Every function is
    a no-op; nothing is ever created or read back."""
    from clear_pipeline.defs.gx_pipeline import iceberg_events

    table = iceberg_events.get_events_table("scdtest")
    assert table is None
    assert iceberg_events.current_event(table, "e1") is None
    assert iceberg_events.current_events_df(table).empty

    event = {"eventId": "e1", "signalIds": ["r1"], "severity": 3}
    merged = iceberg_events.merge_event(table, event)
    assert merged["version"] == 1 and merged["isCurrent"]
    assert merged["signalIds"] == ["r1"]  # passthrough, not persisted anywhere


@pytest.mark.parametrize("interrupted", [False, True])
def test_gold_table_gains_new_columns_on_load(tmp_path, interrupted):
    """A gold table lacking the new columns is migrated additively on load, and
    its pre-migration rows (`retracted` NULL) count as live, not stranded.
    `interrupted`: a prior run committed the columns but died before rewriting
    the snapshot; the next load must still finish the migration."""
    import pyarrow as pa
    from pyiceberg.schema import Schema
    from pyiceberg.types import DoubleType, LongType, NestedField, StringType

    from clear_pipeline.defs import iceberg_catalog
    from clear_pipeline.defs.gx_pipeline import iceberg_signals

    pre_migration_schema = Schema(
        NestedField(1, "externalId", StringType(), required=True),
        NestedField(2, "eventId", StringType(), required=False),
        NestedField(3, "relevanceScore", DoubleType(), required=False),
        NestedField(4, "eventType", StringType(), required=False),
        NestedField(5, "districtKey", StringType(), required=False),
        NestedField(6, "matchOutcome", StringType(), required=False),
        NestedField(7, "severity", LongType(), required=False),
        NestedField(8, "populationAffectedContribution", LongType(), required=False),
        NestedField(9, "casualtiesContribution", LongType(), required=False),
        NestedField(10, "createdAt", StringType(), required=False),
        NestedField(11, "pushedAt", StringType(), required=False),
        NestedField(12, "signalInputJson", StringType(), required=False),
        identifier_field_ids=[1],
    )

    with (
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
    ):
        cat = iceberg_catalog.catalog()
        iceberg_catalog.ensure_namespace(cat, iceberg_signals.NAMESPACE)
        old_table = cat.create_table(
            f"{iceberg_signals.NAMESPACE}.oldsrc_signals", schema=pre_migration_schema
        )
        old_table.append(pa.Table.from_pylist(
            [{"externalId": "pre-1", "eventId": "e1", "relevanceScore": 0.9,
              "eventType": "conflict", "districtKey": "North Darfur",
              "matchOutcome": "new_event", "severity": 3,
              "populationAffectedContribution": None, "casualtiesContribution": 2,
              "createdAt": "2026-09-01T00:00:00Z", "pushedAt": None,
              "signalInputJson": '{"title": "Clash"}'}],
            schema=pre_migration_schema.as_arrow(),
        ))
        if interrupted:
            with old_table.update_schema() as update:
                for field in iceberg_signals._SCHEMA.fields[len(pre_migration_schema.fields):]:
                    update.add_column(field.name, field.field_type)

        table = iceberg_signals.get_signals_table("oldsrc")
        assert "groupKey" in table.schema().column_names
        assert "retracted" in table.schema().column_names
        assert "pushedState" in table.schema().column_names
        assert "glideCode" in table.schema().column_names

        unpushed = iceberg_signals.signals_to_sync(table, can_update=False)["create"]
        assert [row["externalId"] for row in unpushed] == ["pre-1"], \
            "a pre-migration row reads retracted=NULL, which means live, not retracted"

        # The write path works against the migrated schema.
        iceberg_signals.upsert_signals(table, [{**unpushed[0], "retracted": True}])
        assert iceberg_signals.signals_to_sync(table, can_update=False)["create"] == []


def test_iceberg_signals_type1_upsert(tmp_path):
    """Gold signals is Type-1 (§6): a second upsert with the same
    externalId updates in place, no history row spawned — the opposite of
    the events table's SCD2 behavior above."""
    from clear_pipeline.defs.gx_pipeline import iceberg_signals

    with (
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
    ):
        table = iceberg_signals.get_signals_table("scdtest")
        row = {
            "externalId": "r1", "eventId": "e1", "relevanceScore": 0.9,
            "eventType": "conflict", "districtKey": "North Darfur",
            "matchOutcome": "new_event", "severity": 3,
            "populationAffectedContribution": None, "casualtiesContribution": 2,
            "createdAt": "2026-09-01T00:00:00Z", "pushedAt": None,
            "signalInput": {"title": "Clash"},
        }

        iceberg_signals.upsert_signals(table, [row])
        assert len(iceberg_signals.signals_to_sync(table, can_update=False)["create"]) == 1

        # Mark pushed — same externalId, updates in place.
        pushed = {**row, "pushedAt": "2026-09-01T01:00:00Z"}
        iceberg_signals.upsert_signals(table, [pushed])

        all_rows = table.scan().to_pandas()
        assert len(all_rows) == 1, "Type-1: update in place, no history row"
        assert iceberg_signals.signals_to_sync(table, can_update=False)["create"] == []


# ─── silver location check ───────────────────────────────────────────────────

def _silver_check(source):
    return next(d for d in build_gx_source_assets(source)
                if isinstance(d, dg.AssetChecksDefinition) and d.check_key.name == "silver_completeness")


def _silver_df(*signal_inputs: dict) -> pd.DataFrame:
    return pd.DataFrame([
        {"externalId": f"e{i}", "publishedAt": "2026-11-01T00:00:00Z", "title": "t", "description": "d",
         "severity": 3, "lat": s.get("lat"), "lng": s.get("lng"), "geoparsedData": s.get("geoparsedData"),
         "signalInput": s}
        for i, s in enumerate(signal_inputs)
    ])


@pytest.mark.parametrize("signal_input", [
    {"locationId": "loc-1"},
    {"lat": 15.6, "lng": 32.5},
    {"geoparsedData": {"display_name": "Khartoum, Sudan"}},
    {"countryIds": ["loc-sdn"]},
])
def test_silver_check_accepts_any_location_anchor(signal_input):
    result = _silver_check(PartialSeverityFakeSource())(_silver_df(signal_input))
    assert result.passed
    assert result.metadata["unlocated"].value == []


def test_silver_check_warns_on_an_unlocated_minority():
    located = {"countryIds": ["loc-sdn"]}
    result = _silver_check(PartialSeverityFakeSource())(_silver_df(located, located, {"lat": 15.6}))
    assert not result.passed
    assert result.severity == dg.AssetCheckSeverity.WARN
    assert result.metadata["unlocated"].value == ["e2"]


def test_silver_check_blocks_a_mostly_unlocated_batch():
    result = _silver_check(PartialSeverityFakeSource())(_silver_df({}, {"countryIds": []}, {"locationId": "l"}))
    assert not result.passed
    assert result.severity == dg.AssetCheckSeverity.ERROR


# ══════════════════════════════════════════════════════════════════════════
# `geo_resolution_rate` is source-aware. A source that geoparses WARNs when a
# batch mostly lacks a district (a real resolution miss); a source that never
# geoparses (sudan_witness — CIR point coords, so districtKey is structurally
# null) observes without WARNing, since `_match` legitimately keys each such
# signal as its own event.
# ══════════════════════════════════════════════════════════════════════════
class NonGeoparsingFakeSource(FakeSource):
    """A source that anchors on point coords and never geoparses, like
    sudan_witness: districtKey is always null, which is expected, not a miss."""

    resolves_district = False


def _geo_check(source):
    return next(d for d in build_gx_source_assets(source)
                if isinstance(d, dg.AssetChecksDefinition) and d.check_key.name == "geo_resolution_rate")


def _geo_df(*district_keys) -> pd.DataFrame:
    return pd.DataFrame([{"districtKey": k} for k in district_keys])


def test_geo_check_warns_when_a_resolving_source_mostly_lacks_a_district():
    # Default source geoparses; 3/4 rows null districtKey is a real resolution
    # miss → observational WARN (non-blocking).
    result = _geo_check(FakeSource())(_geo_df(None, None, None, "Khartoum"))
    assert not result.passed
    assert result.severity == dg.AssetCheckSeverity.WARN


def test_geo_check_does_not_warn_for_a_source_that_never_resolves_districts():
    # sudan_witness-style source: a structurally-null districtKey is expected,
    # so the check passes and records why rather than crying wolf every run.
    result = _geo_check(NonGeoparsingFakeSource())(_geo_df(None, None, None))
    assert result.passed
    assert result.metadata["skipped"].value == "source does not resolve districts"


def _acled_geo_asset():
    src = ACLEDGXSource()
    return next(
        d for d in build_gx_source_assets(src)
        if isinstance(d, dg.AssetsDefinition) and d.key.path[-1] == "acled_geo"
    )


def _acled_classify_df(geo_precision: str) -> pd.DataFrame:
    return pd.DataFrame([{
        "title": "Battles in Nyala",
        "description": "Clashes reported.",
        "geoparsedData": {},
        "signalInput": {
            "lat": 12.0, "lng": 24.9, "description": "Clashes reported.",
            "rawData": {"geo_precision": geo_precision, "country": "Sudan",
                        "latitude": 12.0, "longitude": 24.9},
        },
    }])


def test_acled_geo_trusts_a_precise_point_keeps_coords_and_sets_point_district():
    from clear_pipeline.defs.gx_pipeline import text_placement
    from clear_pipeline.providers.location import PlacedBy, Placement

    calls: dict[str, object] = {}

    def fake_source_point(title, text, country, point, **kw):
        calls["source_point"] = (country, point, kw.get("country_code"))
        return Placement(location_id=None, placed_by=PlacedBy.SOURCE_KEPT, area_id="nyala")

    def fake_text(*a, **k):
        calls["text"] = True
        return None

    with (
        patch.object(text_placement, "plan_from_source_point", fake_source_point),
        patch.object(text_placement, "plan_from_text", fake_text),
        patch.object(text_placement, "refresh_locations", lambda **k: None),
        patch.object(text_placement, "containing_district", {"nyala": "south_darfur"}.get),
    ):
        out = _acled_geo_asset()(context=dg.build_asset_context(), classify_df=_acled_classify_df("1"))

    assert "source_point" in calls and "text" not in calls
    assert calls["source_point"] == ("Sudan", (12.0, 24.9), None)
    si = out["signalInput"].iloc[0]
    assert si["lat"] == 12.0 and si["lng"] == 24.9
    assert out["districtKey"].iloc[0] == "south_darfur"


def test_acled_geo_drops_a_coarse_point_only_when_text_resolves():
    from clear_pipeline.defs.gx_pipeline import text_placement
    from clear_pipeline.providers.location import PlacedBy, Placement

    calls: dict[str, object] = {}

    def fake_source_point(*a, **k):
        calls["source_point"] = True
        return None

    def fake_coarse(title, text, country, point, **kw):
        calls["coarse"] = (country, point, kw.get("country_code"))
        return Placement(location_id="town-1", placed_by=PlacedBy.ALIAS, area_id="state")

    with (
        patch.object(text_placement, "plan_from_source_point", fake_source_point),
        patch.object(text_placement, "plan_from_coarse_point", fake_coarse),
        patch.object(text_placement, "country_code_at", lambda *a, **k: "sd"),
        patch.object(text_placement, "refresh_locations", lambda **k: None),
        patch.object(text_placement, "containing_district", lambda _id: None),
    ):
        out = _acled_geo_asset()(context=dg.build_asset_context(), classify_df=_acled_classify_df("3"))

    assert "source_point" not in calls
    assert calls["coarse"] == ("Sudan", (12.0, 24.9), "sd")
    si = out["signalInput"].iloc[0]
    assert si["locationId"] == "town-1"
    assert "lat" not in si and "lng" not in si


def test_acled_geo_keeps_coarse_coords_when_text_cannot_resolve():
    from clear_pipeline.defs.gx_pipeline import text_placement
    from clear_pipeline.providers.location import PlacedBy, Placement

    def fake_source_point(*a, **k):
        return None

    def fake_coarse(title, text, country, point, **kw):
        return Placement(location_id=None, placed_by=PlacedBy.SOURCE_KEPT, area_id=None)

    with (
        patch.object(text_placement, "plan_from_source_point", fake_source_point),
        patch.object(text_placement, "plan_from_coarse_point", fake_coarse),
        patch.object(text_placement, "country_code_at", lambda *a, **k: "sd"),
        patch.object(text_placement, "refresh_locations", lambda **k: None),
        patch.object(text_placement, "containing_district", lambda _id: None),
    ):
        out = _acled_geo_asset()(context=dg.build_asset_context(), classify_df=_acled_classify_df("3"))

    si = out["signalInput"].iloc[0]
    assert si["lat"] == 12.0 and si["lng"] == 24.9
    assert "locationId" not in si


def test_acled_geo_keeps_a_trusted_point_outside_the_placement_flow(monkeypatch):
    from clear_pipeline.defs.gx_pipeline import text_placement
    from clear_pipeline.providers import geoparser
    from clear_pipeline.signals.config import settings

    monkeypatch.setattr(settings, "placement_flow_country_codes", "sd")
    monkeypatch.setattr(geoparser, "country_from_coords", lambda lat, lng: "af")
    monkeypatch.setattr(text_placement, "refresh_locations", lambda **k: None)
    monkeypatch.setattr(text_placement, "containing_district", lambda _id: None)

    df = pd.DataFrame([{
        "title": "Clashes in Kabul",
        "description": "Fighting reported.",
        "geoparsedData": {},
        "signalInput": {
            "lat": 34.5, "lng": 69.2, "description": "Fighting reported.",
            "rawData": {"geo_precision": "1", "country": "Afghanistan",
                        "latitude": 34.5, "longitude": 69.2},
        },
    }])
    out = _acled_geo_asset()(context=dg.build_asset_context(), classify_df=df)

    si = out["signalInput"].iloc[0]
    assert si["lat"] == 34.5 and si["lng"] == 69.2
    assert "locationId" not in si


def _dataminr_geo_asset():
    src = DataminrGXSource()
    return next(
        d for d in build_gx_source_assets(src)
        if isinstance(d, dg.AssetsDefinition) and d.key.path[-1] == "dataminr_geo"
    )


def _dataminr_classify_df(radius: float) -> pd.DataFrame:
    return pd.DataFrame([{
        "title": "Clashes near town",
        "description": "Fighting reported.",
        "geoparsedData": {},
        "signalInput": {
            "lat": 12.0, "lng": 24.9, "description": "Fighting reported.",
            "rawData": {"estimatedEventLocation": {"probabilityRadius": radius, "coordinates": [12.0, 24.9]}},
        },
    }])


def test_dataminr_geo_trusts_a_tight_radius_and_keeps_coords():
    from clear_pipeline.defs.gx_pipeline import text_placement
    from clear_pipeline.defs.signals import placement
    from clear_pipeline.providers.location import PlacedBy, Placement

    calls: dict[str, object] = {}

    def fake_source_point(title, text, country, point, **kw):
        calls["source_point"] = (country, point, kw.get("country_code"))
        return Placement(location_id=None, placed_by=PlacedBy.SOURCE_KEPT, area_id="nyala")

    def fake_text(*a, **k):
        calls["text"] = True
        return None

    with (
        patch.object(text_placement, "plan_from_source_point", fake_source_point),
        patch.object(text_placement, "plan_from_text", fake_text),
        patch.object(text_placement, "refresh_locations", lambda **k: None),
        patch.object(text_placement, "containing_district", lambda _id: None),
        patch.object(placement, "country_at", lambda lat, lng: ("Sudan", "sd")),
    ):
        out = _dataminr_geo_asset()(context=dg.build_asset_context(), classify_df=_dataminr_classify_df(3.0))

    assert "source_point" in calls and "text" not in calls
    assert calls["source_point"] == ("Sudan", (12.0, 24.9), "sd")
    si = out["signalInput"].iloc[0]
    assert si["lat"] == 12.0 and si["lng"] == 24.9


def _dataminr_neighbour_classify_df() -> pd.DataFrame:
    return pd.DataFrame([{
        "title": "Clashes in Adre",
        "description": "Fighting reported.",
        "geoparsedData": {},
        "signalInput": {
            "lat": 13.47, "lng": 22.2, "description": "Fighting reported.",
            "rawData": {"estimatedEventLocation": {"probabilityRadius": 3.0, "coordinates": [13.47, 22.2]}},
        },
    }])


def test_dataminr_geo_keeps_a_trusted_point_in_a_neighbour_country(monkeypatch):
    from clear_pipeline.defs.gx_pipeline import text_placement
    from clear_pipeline.defs.signals import placement
    from clear_pipeline.signals.config import settings

    monkeypatch.setattr(settings, "placement_flow_country_codes", "sd")
    monkeypatch.setattr(placement.clear_api, "location_placement", lambda lat, lng: None)
    monkeypatch.setattr(placement.location, "_get_locations", lambda: [])
    monkeypatch.setattr(text_placement, "refresh_locations", lambda **k: None)
    monkeypatch.setattr(text_placement, "containing_district", lambda _id: None)

    def must_not_run(*a, **k):
        raise AssertionError("a point in a neighbour country must not enter the Sudan flow")

    monkeypatch.setattr(text_placement, "plan_from_source_point", must_not_run)
    monkeypatch.setattr(text_placement, "plan_from_text", must_not_run)

    out = _dataminr_geo_asset()(context=dg.build_asset_context(), classify_df=_dataminr_neighbour_classify_df())

    si = out["signalInput"].iloc[0]
    assert si["lat"] == 13.47 and si["lng"] == 22.2
    assert "locationId" not in si


# ── document source: envelope survival through the factory (C-1661) ───────────
class DocFakeSource(FakeSource):
    """A *document* source: one report fans out into two pre-routed segments, each
    carrying its own chunks in an ``_envelope`` inside its silver signalInput. No
    ``extract`` hook, so the factory calls the 2-arg ``to_silver_inputs`` directly
    (the extraction-key machinery is a separate concern). Reuses ``source =
    'fakesrc'`` so the existing ROUTER_SOURCES patch + asset keys apply."""

    def __init__(self):
        super().__init__()
        self._records = [{"id": "rep1", "ts": "2026-09-01T00:00:00Z", "title": "Report One"}]

    def _segment(self, source_id, rid, i, *, occ=True, ana=True):
        return {
            "sourceId": source_id,
            "externalId": f"fakesrc:{rid}#s{i}",
            "title": f"{rid} seg {i}",
            # A lead that must NOT be used: a document segment embeds its CARRIED
            # chunks, not a re-chunk of title+lead. The assertion keys off this.
            "description": "PLACEHOLDER LEAD — should never be embedded",
            "severity": 3,
            "casualties": 1,
            "publishedAt": "2026-09-01T00:00:00Z",
            "geoparsedData": {"display_name": "Testville, Test State, Testland"},
            "_envelope": {
                "chunks": [{"chunk_index": 0, "page_start": i + 1, "page_end": i + 1,
                            "text": f"CARRIED chunk {rid} s{i}"}],
                "images": [],
                "occurrence": occ, "analysis": ana, "segment_index": i,
            },
        }

    def to_silver_inputs(self, record, source_id):
        rid = record["id"]
        return [self._segment(source_id, rid, 0), self._segment(source_id, rid, 1)]


class MixedRouteDocFakeSource(DocFakeSource):
    """Two segments with DIFFERENT carried routes: s0 occurrence-only, s1
    analysis-only. Run with the REAL router (no `route` patch) so the split proves
    `_route` actually restored the envelope and honored the carried decision — if
    `apply_envelope` were dropped, both segments would fail safe to occurrence and
    the assertion would break."""

    def to_silver_inputs(self, record, source_id):
        rid = record["id"]
        return [self._segment(source_id, rid, 0, occ=True, ana=False),
                self._segment(source_id, rid, 1, occ=False, ana=True)]


def _run_doc_with_context(tmp_path, route_fn=None, *, source=None, context_active, gate_active=False):
    """Like `_run_with_context` but for a fan-out document source. ``route_fn=None``
    uses the REAL router (so a pre-routed segment drives its own branch); passing a
    function patches ``route`` to it (fixed routing)."""
    import contextlib

    fake_s3 = FakeS3()
    created, kb_upserts = [], []

    def fake_create_signal(input_data):
        row = {**input_data, "id": f"sig-{len(created)}",
               "generalLocation": {"id": "loc-1", "level": 2, "ancestorIds": []}}
        created.append(row)
        return row

    def fake_upsert(**kwargs):
        kb_upserts.append(kwargs)
        return {"reportId": kwargs["report_id"], "chunksDeleted": 0,
                "chunksInserted": len(kwargs["chunks"])}

    with patch("clear_pipeline.defs.gx_pipeline.factory.ROUTER_SOURCES", frozenset({"fakesrc"})):
        defs_list = build_gx_source_assets(source or DocFakeSource())
    assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
    checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]
    with contextlib.ExitStack() as stack:
        p = stack.enter_context
        p(patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=fake_s3))
        p(patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"))
        p(patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"))
        p(patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"))
        p(patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync", side_effect=fake_create_signal))
        p(patch("clear_pipeline.defs.gx_pipeline.factory.settings.router_gate_active", gate_active))
        p(patch("clear_pipeline.defs.gx_pipeline.factory.settings.router_context_active", context_active))
        p(patch("clear_pipeline.providers.embedding.make_embedding_provider", return_value=_FakeEmbedder()))
        p(patch("clear_pipeline.providers.clear_api.upsert_knowledgebase_chunks", side_effect=fake_upsert))
        p(patch("clear_pipeline.providers.nominatim.reverse", return_value=None))
        mock_classify = p(patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal"))
        mock_classify.return_value.relevance = 0.9
        mock_classify.return_value.type_level_2 = "conflict"
        mock_classify.return_value.disaster_types = ["cv"]
        if route_fn is not None:
            p(patch("clear_pipeline.defs.gx_pipeline.factory.route", side_effect=route_fn))
        else:
            # Real router: a pre-routed segment short-circuits before any gate, so
            # no LLM is needed — stub the provider so construction never reaches out.
            p(patch("clear_pipeline.defs.gx_pipeline.factory.make_llm_provider", return_value=object()))
        result = dg.materialize(assets + checks)
    assert result.success
    return created, kb_upserts


def test_document_envelope_reaches_context_as_carried_chunks(tmp_path):
    # The envelope rides a SEPARATE `envelope` column through silver → classify →
    # route → context; `_context` restores it, so the KB embeds the CARRIED chunks
    # (not a re-chunk of title+lead). Both segments share one report-level key.
    created, kb_upserts = _run_doc_with_context(
        tmp_path, lambda *a, **k: _BOTH, context_active=True,
    )
    assert len(kb_upserts) == 1                     # two segments, one report upsert
    (up,) = kb_upserts
    assert up["report_id"] == "rep1"                # #s<i> + source prefix stripped → bare native id
    texts = [c["chunkText"] for c in up["chunks"]]
    assert texts == ["CARRIED chunk rep1 s0", "CARRIED chunk rep1 s1"]
    assert "PLACEHOLDER LEAD" not in " ".join(texts)  # the lead was NOT embedded


def test_document_envelope_never_leaks_into_pushed_signals(tmp_path):
    created, _ = _run_doc_with_context(
        tmp_path, lambda *a, **k: _OCCURRENCE, context_active=True, gate_active=True,
    )
    assert len(created) == 2
    for sig in created:
        assert "_envelope" not in sig
        assert not any(k == "_envelope" for k in sig)


def test_real_router_honors_carried_routes_per_segment(tmp_path):
    # No `route` patch — the REAL router runs. s0 (occurrence-only) reaches the
    # event branch and NOT context; s1 (analysis-only) reaches context and, with
    # the gate active, creates NO signal. This holds ONLY because `_route` restored
    # the envelope (apply_envelope) so each segment is pre-routed to its carried
    # label — drop that and both segments fail safe to occurrence and this breaks.
    created, kb_upserts = _run_doc_with_context(
        tmp_path, source=MixedRouteDocFakeSource(), context_active=True, gate_active=True,
    )
    assert [c["externalId"] for c in created] == ["fakesrc:rep1#s0"]  # occurrence-only
    assert len(kb_upserts) == 1
    (up,) = kb_upserts
    assert up["report_id"] == "rep1"
    assert [c["chunkText"] for c in up["chunks"]] == ["CARRIED chunk rep1 s1"]  # analysis-only


def test_reliefweb_gx_has_a_stopped_daily_schedule_not_a_poll_sensor():
    from clear_pipeline.defs.gx_pipeline.reliefweb_source import ReliefWebGXSource

    defs = build_gx_source_assets(ReliefWebGXSource())
    scheds = [d for d in defs if isinstance(d, dg.ScheduleDefinition)]
    assert len(scheds) == 1
    (sched,) = scheds
    assert sched.name == "reliefweb_gx_schedule"
    assert sched.cron_schedule == "0 7 * * *"
    assert sched.default_status == dg.DefaultScheduleStatus.STOPPED
    assert not [d for d in defs if isinstance(d, dg.SensorDefinition)]  # no poll sensor
    # A source without a schedule_cron (FakeSource) gets no schedule.
    assert not [d for d in build_gx_source_assets(FakeSource()) if isinstance(d, dg.ScheduleDefinition)]


# ══════════════════════════════════════════════════════════════════════════
# Grouping key (`<source>_temporal`): district + primary glide code (one code
# per level-3 type), as providers/event.py groups — not the level-2 eventType.
# ══════════════════════════════════════════════════════════════════════════


def _run_temporal(rows, open_events=None):
    defs_list = build_gx_source_assets(FakeSource())
    temporal = next(
        d for d in defs_list
        if isinstance(d, dg.AssetsDefinition) and "fakesrc_temporal" in [k.to_user_string() for k in d.keys]
    )
    open_df = pd.DataFrame(open_events or [], columns=["eventId", "districtKey", "eventType", "glideCode",
                                                       "lastSignalCreatedAt"])
    with patch("clear_pipeline.defs.gx_pipeline.factory.iceberg_events.current_events_df", return_value=open_df):
        return temporal(context=dg.build_asset_context(), geo_df=pd.DataFrame(rows))


def _geo_row(district, event_type, glide):
    return {"districtKey": district, "eventType": event_type, "glideCode": glide}


def test_temporal_same_level_2_other_level_3_makes_two_events():
    # Air / drone strike and shelling share the level-2 type.
    out = _run_temporal([
        _geo_row("d1", "explosions / remote violence", "rs"),
        _geo_row("d1", "explosions / remote violence", "rm"),
    ])
    assert list(out["matchOutcome"]) == ["new_event", "new_event"]
    assert out["eventId"][0] != out["eventId"][1]


def test_temporal_same_district_and_code_merges_within_a_batch():
    out = _run_temporal([
        _geo_row("d1", "explosions / remote violence", "rs"),
        _geo_row("d1", "explosions / remote violence", "rs"),
    ])
    assert list(out["matchOutcome"]) == ["new_event", "merged"]
    assert out["eventId"][0] == out["eventId"][1]


def test_temporal_merges_into_an_open_gold_event_by_code():
    recent = datetime.now(UTC).isoformat()
    out = _run_temporal(
        [_geo_row("d1", "explosions / remote violence", "rs")],
        open_events=[
            {"eventId": "evt-rm", "districtKey": "d1", "eventType": "explosions / remote violence",
             "glideCode": "rm", "lastSignalCreatedAt": recent},
            {"eventId": "evt-rs", "districtKey": "d1", "eventType": "explosions / remote violence",
             "glideCode": "rs", "lastSignalCreatedAt": recent},
        ],
    )
    assert list(out["eventId"]) == ["evt-rs"]
    assert list(out["matchOutcome"]) == ["merged"]


class RevisedFakeSource(FakeSource):
    def __init__(self, records, *, parses: bool):
        super().__init__()
        self._records = records
        self.parses = parses

    def content_hash(self, record):
        return record["rev"]

    def quarantine_reason(self, record):
        return None

    def parse(self, raw):
        if not self.parses:
            raise Quarantined("no parser yet")
        return super().parse(raw)

    def replay_record(self, raw, meta):
        return json.loads(raw)


def test_a_replay_sends_only_the_newest_revision_and_leaves_its_raw_copy_untouched(tmp_path):
    s3, created = FakeS3(), []
    record = {"id": "r1", "ts": "2026-09-01T00:00:00Z", "lat": 12.0, "lng": 30.0}

    def run(source, replay=False):
        defs_list = build_gx_source_assets(source)
        assets = [d for d in defs_list if isinstance(d, dg.AssetsDefinition)]
        checks = [d for d in defs_list if isinstance(d, dg.AssetChecksDefinition)]
        with (
            patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=s3),
            patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
            patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
            patch("clear_pipeline.defs.gx_pipeline.factory.create_signal_for_sync",
                  side_effect=lambda data: created.append(data) or {"id": f"sig-{len(created)}", **data}),
            patch("clear_pipeline.defs.gx_pipeline.factory.classify_signal") as classify,
        ):
            classify.return_value.relevance = 0.9
            classify.return_value.type_level_2 = "conflict"
            classify.return_value.disaster_types = ["cv"]
            run_config = {"ops": {"fakesrc_bronze": {"config": {"replay": True}}}} if replay else None
            return dg.materialize(assets + checks, run_config=run_config, raise_on_error=False)

    run(RevisedFakeSource([{**record, "rev": "a", "title": "First count"}], parses=False))
    run(RevisedFakeSource([{**record, "rev": "b", "title": "Revised count"}], parses=False))
    raw_written = {k: v for k, v in s3.modified.items() if k.startswith("raw/")}

    assert run(RevisedFakeSource([], parses=True), replay=True).success

    assert [s["title"] for s in created] == ["Revised count"]
    assert [k for k in s3.objects if k.startswith("quarantine/")] == []
    assert {k: v for k, v in s3.modified.items() if k.startswith("raw/")} == raw_written


def test_an_idmc_replay_reads_its_quarantined_record_back_into_bronze(tmp_path):
    s3, source = FakeS3(), IDMCGXSource()
    src = source.source
    record = {"idu_id": "1", "event_id": 81000, "created_at": "2026-09-01T00:00:00Z", "content_hash": "h1"}
    s3.put_object("test-bucket", f"quarantine/{src}/2026-09-01/1/h1.json", json.dumps(record))
    s3.put_object("test-bucket", f"quarantine/{src}/2026-09-01/1/h1.meta.json",
                  json.dumps({"reason": "no event_id", "stage": "silver"}))
    bronze = next(d for d in build_gx_source_assets(source)
                  if isinstance(d, dg.AssetsDefinition) and d.key.path[-1] == f"{src}_bronze")

    with (
        patch("clear_pipeline.defs.gx_pipeline.factory.lake.s3_client", return_value=s3),
        patch("clear_pipeline.defs.gx_pipeline.factory.settings.s3_bucket", "test-bucket"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_warehouse", f"file://{tmp_path / 'warehouse'}"),
        patch("clear_pipeline.defs.iceberg_catalog.settings.iceberg_catalog_uri", f"sqlite:///{tmp_path / 'catalog.db'}"),
    ):
        result = dg.materialize(
            [bronze], run_config={"ops": {f"{src}_bronze": {"config": {"replay": True}}}}, raise_on_error=False
        )

    assert result.success
    assert result.output_for_node(f"{src}_bronze")["externalId"].tolist() == ["1"]


def test_a_late_signal_merged_into_an_event_does_not_move_its_last_signal_back():
    match = next(d for d in build_gx_source_assets(FakeSource())
                 if isinstance(d, dg.AssetsDefinition) and d.key.path[-1] == "fakesrc_match")
    event = {
        "eventId": "e1", "districtKey": "Test State", "eventType": "conflict", "glideCode": "cv",
        "title": "Clashes", "description": "d", "severity": 3, "casualties": None, "signalIds": ["s0"],
        "startedAt": "2026-09-05T00:00:00Z", "firstSignalCreatedAt": "2026-09-05T00:00:00Z",
        "lastSignalCreatedAt": "2026-09-10T00:00:00Z",
    }
    replayed = pd.DataFrame([{
        "eventId": "e1", "matchOutcome": "merged", "districtKey": "Test State", "eventType": "conflict",
        "glideCode": "cv", "title": "Clashes", "description": "d", "severity": 3, "signalId": "s1",
        "externalId": "fakesrc:r1", "publishedAt": "2026-09-01T00:00:00Z", "relevanceScore": 0.9,
        "groupKey": None, "retracted": False, "signalInput": {},
    }])

    with patch("clear_pipeline.defs.gx_pipeline.factory.iceberg_events.current_event", return_value=event):
        (bundle,) = match(context=dg.build_asset_context(), temporal_df=replayed)

    assert bundle["lastSignalCreatedAt"] == "2026-09-10T00:00:00Z"
