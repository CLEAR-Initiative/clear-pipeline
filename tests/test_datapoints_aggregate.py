"""Tests for kb_datapoint_aggregations — the asset that
triggers clear-api's four-tier refresh.

The asset itself is a thin coordinator: check first-run state → pick
window → call refresh mutation → surface the result. Tests cover the
window-selection branches and the failure-mode fallbacks that matter
for correctness (existence-check hiccups must not silently
under-refresh).
"""

import os
from unittest.mock import patch

import dagster as dg
import pytest

from clear_pipeline.defs.knowledgebase.datapoints_aggregate import (
    kb_datapoint_aggregations,
    refresh_country_datapoint_aggregation,
)
from clear_pipeline.providers import clear_api

_AGG = "clear_pipeline.defs.knowledgebase.datapoints_aggregate"


def _build_op_context():
    """Dagster requires a real BaseDirectExecutionContext for direct
    asset invocation — a MagicMock trips the isinstance check.
    `build_asset_context()` produces a lightweight one with in-memory
    log capture and metadata accumulation, exactly what these tests
    need. The asset is partitioned by country iso3 — materialize `sdn`."""
    return dg.build_asset_context(partition_key="sdn")


class TestAggregationAsset:
    @pytest.fixture(autouse=True)
    def _mock_country_resolve(self):
        # The asset resolves its partition iso3 → a clear-api location id before
        # the first-run check; stub it so the window-selection tests don't need a
        # live clear-api. (None would also work — it just means an unscoped call.)
        with patch(
            "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.resolve_country_location_id_by_iso3",
            return_value="loc-sdn",
        ):
            yield

    def test_skips_when_no_new_reports_landed(self):
        # If the extraction asset produced no summaries, there's
        # nothing to trigger a refresh over — bail early rather than
        # calling clear-api and racking up a no-op mutation.
        with patch(
            "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.refresh_aggregated_datapoints",
        ) as mock_refresh:
            result = kb_datapoint_aggregations(
                _build_op_context(), kb_datapoints=[],
            )
        mock_refresh.assert_not_called()
        assert result["skipped"] is True
        assert result["computed_buckets"] == 0

    def test_first_run_uses_initial_window(self):
        # Fresh pipeline: no current aggregated_datapoints rows exist,
        # so has_aggregated_datapoints returns False → asset must pick
        # the wider initial window and log mode="initial-backfill".
        os.environ.pop("KB_AGGREGATION_LOOKBACK_DAYS", None)
        os.environ.pop("KB_AGGREGATION_INITIAL_LOOKBACK_DAYS", None)

        with (
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.has_aggregated_datapoints",
                return_value=False,
            ),
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.refresh_aggregated_datapoints",
            ) as mock_refresh,
        ):
            mock_refresh.return_value = {
                "computedBuckets": 5,
                "supersededBuckets": 0,
                "schemaVersion": "v1",
            }
            ctx = _build_op_context()
            kb_datapoint_aggregations(
                ctx, kb_datapoints=[{"report_id": "r1"}],
            )
            # The `from_iso` argument should be ~90 days before `to_iso`
            call_kwargs = mock_refresh.call_args.kwargs
            from_dt = _parse_iso(call_kwargs["from_iso"])
            to_dt = _parse_iso(call_kwargs["to_iso"])
            days_between = (to_dt - from_dt).days
            assert 89 <= days_between <= 91, f"initial window should be ~90d, got {days_between}"

    def test_unresolved_iso3_forces_initial_window(self):
        # F1: a new country whose iso3 doesn't resolve to a location id must NOT
        # fall through to the global has_aggregated check (which would read as
        # "populated" and pick the weekly window, so the country never backfills).
        # None short-circuits the check and forces the wide initial window.
        os.environ.pop("KB_AGGREGATION_INITIAL_LOOKBACK_DAYS", None)
        with (
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.resolve_country_location_id_by_iso3",
                return_value=None,
            ),
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.has_aggregated_datapoints",
            ) as mock_has,
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.refresh_aggregated_datapoints",
            ) as mock_refresh,
        ):
            mock_refresh.return_value = {
                "computedBuckets": 1, "supersededBuckets": 0, "schemaVersion": "v1",
            }
            kb_datapoint_aggregations(
                _build_op_context(), kb_datapoints=[{"report_id": "r1"}],
            )
            mock_has.assert_not_called()  # None short-circuits the existence check
            call_kwargs = mock_refresh.call_args.kwargs
            days = (_parse_iso(call_kwargs["to_iso"]) - _parse_iso(call_kwargs["from_iso"])).days
            assert 89 <= days <= 91, f"unresolved iso3 must use the ~90d window, got {days}"
            assert call_kwargs["country_location_id"] is None  # global (unscoped) refresh

    def test_subsequent_run_uses_weekly_window(self):
        # Populated cache: has_aggregated_datapoints returns True →
        # asset picks the narrower weekly window.
        os.environ.pop("KB_AGGREGATION_LOOKBACK_DAYS", None)

        with (
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.has_aggregated_datapoints",
                return_value=True,
            ),
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.refresh_aggregated_datapoints",
            ) as mock_refresh,
        ):
            mock_refresh.return_value = {
                "computedBuckets": 2,
                "supersededBuckets": 2,
                "schemaVersion": "v1",
            }
            kb_datapoint_aggregations(
                _build_op_context(), kb_datapoints=[{"report_id": "r1"}],
            )
            call_kwargs = mock_refresh.call_args.kwargs
            from_dt = _parse_iso(call_kwargs["from_iso"])
            to_dt = _parse_iso(call_kwargs["to_iso"])
            days_between = (to_dt - from_dt).days
            assert 6 <= days_between <= 8, f"weekly window should be ~7d, got {days_between}"

    def test_existence_check_failure_falls_back_to_initial_window(self):
        # If has_aggregated_datapoints throws (clear-api hiccup), we
        # MUST fall back to the wider window rather than silently
        # under-refreshing. The safer bias here is "recompute more"
        # since aggregation is idempotent.
        with (
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.has_aggregated_datapoints",
                side_effect=RuntimeError("clear-api 500"),
            ),
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.refresh_aggregated_datapoints",
            ) as mock_refresh,
        ):
            mock_refresh.return_value = {
                "computedBuckets": 1,
                "supersededBuckets": 0,
                "schemaVersion": "v1",
            }
            kb_datapoint_aggregations(
                _build_op_context(), kb_datapoints=[{"report_id": "r1"}],
            )
            call_kwargs = mock_refresh.call_args.kwargs
            from_dt = _parse_iso(call_kwargs["from_iso"])
            to_dt = _parse_iso(call_kwargs["to_iso"])
            assert (to_dt - from_dt).days >= 89

    def test_retrospective_widening_is_clamped_to_floor(self):
        # #27: an ancient (hallucinated year) reporting_period_end must not drag
        # the refresh back a decade — the widening is clamped to the retro floor
        # (~400d), not ~3650d to 2016.
        os.environ.pop("KB_AGGREGATION_LOOKBACK_DAYS", None)
        os.environ.pop("KB_AGGREGATION_MAX_RETRO_DAYS", None)
        with (
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.has_aggregated_datapoints",
                return_value=True,
            ),
            patch(
                "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.refresh_aggregated_datapoints",
            ) as mock_refresh,
        ):
            mock_refresh.return_value = {
                "computedBuckets": 0, "supersededBuckets": 0, "schemaVersion": "v1",
            }
            kb_datapoint_aggregations(
                _build_op_context(),
                kb_datapoints=[
                    {"report_id": "r1", "reporting_period_end": "2016-06-30T00:00:00+00:00"},
                ],
            )
            call_kwargs = mock_refresh.call_args.kwargs
            from_dt = _parse_iso(call_kwargs["from_iso"])
            to_dt = _parse_iso(call_kwargs["to_iso"])
            days = (to_dt - from_dt).days
            assert 395 <= days <= 405, f"expected clamp to ~400d, got {days}"

    def test_env_overrides_take_effect(self):
        # KB_AGGREGATION_LOOKBACK_DAYS overrides the compile-time
        # default. Verified by setting an atypical value and checking
        # the window matches.
        os.environ["KB_AGGREGATION_LOOKBACK_DAYS"] = "14"
        try:
            with (
                patch(
                    "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.has_aggregated_datapoints",
                    return_value=True,
                ),
                patch(
                    "clear_pipeline.defs.knowledgebase.datapoints_aggregate.clear_api.refresh_aggregated_datapoints",
                ) as mock_refresh,
            ):
                mock_refresh.return_value = {
                    "computedBuckets": 0, "supersededBuckets": 0, "schemaVersion": "v1",
                }
                kb_datapoint_aggregations(
                    _build_op_context(), kb_datapoints=[{"report_id": "r1"}],
                )
                call_kwargs = mock_refresh.call_args.kwargs
                from_dt = _parse_iso(call_kwargs["from_iso"])
                to_dt = _parse_iso(call_kwargs["to_iso"])
                assert 13 <= (to_dt - from_dt).days <= 15
        finally:
            os.environ.pop("KB_AGGREGATION_LOOKBACK_DAYS", None)


class TestRefreshFunction:
    """The extracted, Dagster-free core shared by the weekly asset and the gx
    context path (C-1661). The window branches are covered via the asset above
    (thin wrapper over this); here we pin the fn's own contract."""

    def _log(self):
        import logging

        return logging.getLogger("test-agg")

    def test_empty_batch_skips_without_calling_clear_api(self):
        with patch(f"{_AGG}.clear_api.refresh_aggregated_datapoints") as mock_refresh:
            result = refresh_country_datapoint_aggregation("sdn", [], self._log())
        mock_refresh.assert_not_called()
        assert result == {"computed_buckets": 0, "superseded_buckets": 0, "skipped": True}

    def test_returns_superset_dict_on_success(self):
        with (
            patch(f"{_AGG}.clear_api.resolve_country_location_id_by_iso3", return_value="loc-sdn"),
            patch(f"{_AGG}.clear_api.has_aggregated_datapoints", return_value=True),
            patch(f"{_AGG}.clear_api.refresh_aggregated_datapoints", return_value={
                "computedBuckets": 3, "supersededBuckets": 1, "schemaVersion": "v1",
                "situationAnalysesInvalidated": 2,
            }),
        ):
            result = refresh_country_datapoint_aggregation(
                "sdn", [{"report_id": "r1"}], self._log(),
            )
        assert result["skipped"] is False
        assert result["computed_buckets"] == 3 and result["superseded_buckets"] == 1
        assert result["situation_analyses_invalidated"] == 2
        assert result["mode"] == "weekly" and result["lookback_days"] >= 1

    def test_clear_api_error_propagates(self):
        # The fn is Dagster-free: a 4xx propagates so each caller decides (the asset
        # raises dg.Failure; the context back-half isolates best-effort).
        with (
            patch(f"{_AGG}.clear_api.resolve_country_location_id_by_iso3", return_value="loc-sdn"),
            patch(f"{_AGG}.clear_api.has_aggregated_datapoints", return_value=True),
            patch(f"{_AGG}.clear_api.refresh_aggregated_datapoints",
                  side_effect=clear_api.ClearApiError("400 bad shape")),
            pytest.raises(clear_api.ClearApiError),
        ):
            refresh_country_datapoint_aggregation("sdn", [{"report_id": "r1"}], self._log())


def test_asset_wrapper_converts_clear_api_error_to_dagster_failure():
    with (
        patch(f"{_AGG}.clear_api.resolve_country_location_id_by_iso3", return_value="loc-sdn"),
        patch(f"{_AGG}.clear_api.has_aggregated_datapoints", return_value=True),
        patch(f"{_AGG}.clear_api.refresh_aggregated_datapoints",
              side_effect=clear_api.ClearApiError("400 bad shape")),
        pytest.raises(dg.Failure),
    ):
        kb_datapoint_aggregations(_build_op_context(), kb_datapoints=[{"report_id": "r1"}])


def _parse_iso(s: str):
    """ISO-8601 → datetime (handles both `Z` and `+00:00` forms)."""
    from datetime import datetime

    return datetime.fromisoformat(s.replace("Z", "+00:00"))


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
