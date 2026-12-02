import logging
from dataclasses import dataclass, field

import pandas as pd


logger = logging.getLogger(__name__)

BLOCK_THRESHOLD = 0.5


@dataclass
class ExpectationOutcome:
    expectation_type: str
    column: str | None
    success: bool
    unexpected_percent: float | None


@dataclass
class GXCheckResult:
    suite_name: str
    row_count: int
    success: bool
    blocked: bool
    outcomes: list[ExpectationOutcome] = field(default_factory=list)

    @property
    def failed(self) -> list[ExpectationOutcome]:
        return [o for o in self.outcomes if not o.success]

    def check_metadata(self) -> dict:
        return {
            "row_count": self.row_count,
            "success": self.success,
            "blocked": self.blocked,
            "expectations": [self._describe(o) for o in self.outcomes],
            "failed_expectations": [self._describe(o) for o in self.failed],
        }

    @staticmethod
    def _describe(o: "ExpectationOutcome") -> str:
        mark = "✓" if o.success else "✗"
        if o.unexpected_percent is not None:
            return f"{mark} {o.expectation_type}({o.column}): {o.unexpected_percent:.1f}% unexpected"
        return f"{mark} {o.expectation_type}({o.column})"


def validate_dataframe(
    df: pd.DataFrame,
    *,
    suite_name: str,
    expectations: list,
    block_threshold: float = BLOCK_THRESHOLD,
) -> GXCheckResult:
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_pandas("gx_pipeline_pandas")
    data_asset = data_source.add_dataframe_asset(name=f"{suite_name}_asset")
    batch_definition = data_asset.add_batch_definition_whole_dataframe(f"{suite_name}_batch")

    suite = gx.ExpectationSuite(name=suite_name)
    for exp in expectations:
        suite.add_expectation(exp)

    batch = batch_definition.get_batch(batch_parameters={"dataframe": df})
    result = batch.validate(suite)

    outcomes: list[ExpectationOutcome] = []
    blocked = False
    for r in result.results:
        unexpected_percent = r.result.get("unexpected_percent")
        config = r.expectation_config
        success = bool(r.success)
        outcome = ExpectationOutcome(
            expectation_type=config.type if config else "unknown",
            column=config.kwargs.get("column") if config else None,
            success=success,
            unexpected_percent=unexpected_percent,
        )
        outcomes.append(outcome)
        if not success:
            if unexpected_percent is None or (unexpected_percent / 100) > block_threshold:
                blocked = True

    check_result = GXCheckResult(
        suite_name=suite_name,
        row_count=len(df),
        success=result.success,
        blocked=blocked,
        outcomes=outcomes,
    )
    logger.info(
        "[gx:%s] rows=%d success=%s blocked=%s failed=%s",
        suite_name,
        check_result.row_count,
        check_result.success,
        check_result.blocked,
        [o.expectation_type for o in check_result.failed],
    )
    return check_result
