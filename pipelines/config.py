"""
Pipeline Configuration — Databricks Delta Lakehouse POC
Defines typed, validated configuration for all pipeline components.
"""

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class PipelineConfig:
    """
    Centralised configuration for the Databricks Delta Lakehouse pipeline.
    All paths, connection details, and tuning parameters are defined here.
    """

    # --- Event Hub (streaming source) ---
    event_hub_conn_str: str
    event_hub_name: str = "events-hub"
    event_hub_consumer_group: str = "$Default"

    # --- Delta Lake paths (medallion) ---
    bronze_path: str = "/delta/bronze/events"
    silver_path: str = "/delta/silver/events"
    gold_path: str = "/delta/gold"

    # --- Checkpoint paths (exactly-once streaming) ---
    checkpoint_path: str = "/checkpoints/bronze"

    # --- Databricks cluster ---
    databricks_host: Optional[str] = None
    databricks_token: Optional[str] = None

    # --- PostgreSQL sink (gold layer) ---
    postgres_url: Optional[str] = None
    postgres_table: str = "analytics.fct_events_hourly"

    # --- Performance tuning ---
    spark_shuffle_partitions: int = 200
    bronze_trigger_interval: str = "30 seconds"
    watermark_delay: str = "10 minutes"

    # --- Data quality thresholds ---
    max_null_rate_pct: float = 1.0
    max_duplicate_rate_pct: float = 0.5

    # --- Z-ordering columns (Delta performance optimisation) ---
    bronze_zorder_cols: list = field(default_factory=lambda: ["event_timestamp", "event_type"])
    silver_zorder_cols: list = field(default_factory=lambda: ["event_timestamp", "event_id", "source_system"])

    def validate(self) -> None:
        """Validate required configuration fields."""
        if not self.event_hub_conn_str:
            raise ValueError("event_hub_conn_str is required")
        if not self.bronze_path.startswith("/delta/"):
            raise ValueError(f"bronze_path must be under /delta/: {self.bronze_path}")
        if not self.silver_path.startswith("/delta/"):
            raise ValueError(f"silver_path must be under /delta/: {self.silver_path}")
        if self.max_null_rate_pct < 0 or self.max_null_rate_pct > 100:
            raise ValueError(f"max_null_rate_pct must be 0-100: {self.max_null_rate_pct}")

    def to_spark_conf(self) -> dict:
        """
        Return Spark config overrides for this pipeline.
        These are applied when initialising the SparkSession.
        """
        return {
            "spark.sql.shuffle.partitions": str(self.spark_shuffle_partitions),
            "spark.databricks.delta.optimizeWrite.enabled": "true",
            "spark.databricks.delta.autoCompact.enabled": "true",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
        }
