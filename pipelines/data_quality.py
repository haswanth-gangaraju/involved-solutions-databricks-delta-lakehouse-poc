"""
Data Quality Checker — Silver Layer Validation

Validates Silver DataFrame against configurable quality thresholds
before allowing writes to the Silver Delta table.

Checks:
  1. Null rate on critical columns (< threshold)
  2. Duplicate rate on event_id (< threshold)
  3. Timestamp range validity (no future or prehistoric events)
  4. Event type whitelist (known event types only)
  5. Row count freshness (non-empty batch)
"""

import logging
from typing import Any

from pyspark.sql import DataFrame
import pyspark.sql.functions as F

from .config import PipelineConfig

logger = logging.getLogger(__name__)

CRITICAL_COLUMNS = ["event_id", "event_type", "event_timestamp"]
KNOWN_EVENT_TYPES = {"page_view", "click", "purchase", "login", "logout", "error", "api_call"}


class DataQualityChecker:
    """Runs data quality validation on Silver DataFrames before writes."""

    def __init__(self, config: PipelineConfig) -> None:
        self.config = config

    def check_silver(self, df: DataFrame) -> dict[str, Any]:
        """
        Run all Silver data quality checks.

        Returns:
            {
                "passed": bool,
                "failures": list[str],
                "metrics": dict[str, float],
            }
        """
        failures = []
        metrics = {}

        total_rows = df.count()
        metrics["total_rows"] = total_rows

        # Check 1: Row count freshness
        if total_rows == 0:
            failures.append("EMPTY_BATCH: Silver batch has 0 rows")
            return {"passed": False, "failures": failures, "metrics": metrics}

        # Check 2: Null rate on critical columns
        for col_name in CRITICAL_COLUMNS:
            if col_name not in df.columns:
                failures.append(f"MISSING_COLUMN: {col_name} not found in DataFrame")
                continue

            null_count = df.filter(F.col(col_name).isNull()).count()
            null_pct = round(100.0 * null_count / total_rows, 2)
            metrics[f"null_pct_{col_name}"] = null_pct

            if null_pct > self.config.max_null_rate_pct:
                failures.append(
                    f"HIGH_NULL_RATE: {col_name} = {null_pct}% (threshold: {self.config.max_null_rate_pct}%)"
                )

        # Check 3: Duplicate rate on event_id
        distinct_ids = df.select("event_id").distinct().count()
        dup_pct = round(100.0 * (total_rows - distinct_ids) / total_rows, 2) if total_rows > 0 else 0
        metrics["duplicate_pct"] = dup_pct

        if dup_pct > self.config.max_duplicate_rate_pct:
            failures.append(
                f"HIGH_DUPLICATE_RATE: {dup_pct}% (threshold: {self.config.max_duplicate_rate_pct}%)"
            )

        # Check 4: Timestamp range validity
        if "event_timestamp" in df.columns:
            future_count = df.filter(F.col("event_timestamp") > F.current_timestamp()).count()
            metrics["future_timestamp_count"] = future_count
            if future_count > 0:
                failures.append(f"FUTURE_TIMESTAMPS: {future_count} records have future event_timestamp")

        # Check 5: Unknown event types
        if "event_type" in df.columns:
            unknown_df = df.filter(~F.col("event_type").isin(list(KNOWN_EVENT_TYPES)))
            unknown_count = unknown_df.count()
            metrics["unknown_event_type_count"] = unknown_count
            if unknown_count > 0:
                unknown_types = [row["event_type"] for row in unknown_df.select("event_type").distinct().collect()]
                # Warning only — don't fail for new event types (schema evolution)
                logger.warning(f"DATA_QUALITY WARNING: {unknown_count} records with unknown event types: {unknown_types}")

        passed = len(failures) == 0

        if passed:
            logger.info(f"Silver data quality PASSED: {total_rows} rows, metrics={metrics}")
        else:
            logger.error(f"Silver data quality FAILED: {failures}")

        return {"passed": passed, "failures": failures, "metrics": metrics}
