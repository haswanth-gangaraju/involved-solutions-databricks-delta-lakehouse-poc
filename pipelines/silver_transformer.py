"""
Silver Layer — Bronze → Silver Delta (Batch Transformation)

Reads raw events from the Bronze Delta table, applies cleaning,
typing, deduplication, and schema enforcement, then writes to Silver.

Key features:
- Schema enforcement with explicit column typing
- Deduplication via event_id with last-write-wins
- Null-rate and data quality validation before writing
- Delta MERGE for upsert semantics (idempotent re-runs)
- Modular, OOP design — each transformation is a separate method
"""

import logging
from datetime import datetime
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
import pyspark.sql.types as T

from .config import PipelineConfig
from .data_quality import DataQualityChecker

logger = logging.getLogger(__name__)


# Silver schema — cleaned, typed event structure
SILVER_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType(), False),          # Dedup key
    T.StructField("event_type", T.StringType(), False),
    T.StructField("event_timestamp", T.TimestampType(), False),
    T.StructField("source_system", T.StringType(), True),
    T.StructField("user_id", T.StringType(), True),
    T.StructField("session_id", T.StringType(), True),
    T.StructField("payload", T.StringType(), True),            # Cleaned JSON string
    T.StructField("region", T.StringType(), True),
    T.StructField("is_valid", T.BooleanType(), False),
    T.StructField("_bronze_ingested_at", T.TimestampType(), True),
    T.StructField("_silver_processed_at", T.TimestampType(), False),
])


class SilverTransformer:
    """
    Transforms Bronze raw events into clean, typed Silver records.

    Silver layer guarantees:
    - No duplicates (event_id deduplication)
    - Schema-enforced types (all columns explicitly cast)
    - Null-rate validation (configurable thresholds)
    - Idempotent re-runs via Delta MERGE (upsert on event_id)
    """

    def __init__(self, config: PipelineConfig, spark: Optional[SparkSession] = None) -> None:
        self.config = config
        self.config.validate()
        self._spark = spark
        self._quality_checker = DataQualityChecker(config)

    @property
    def spark(self) -> SparkSession:
        if self._spark is None:
            raise RuntimeError("SparkSession not provided.")
        return self._spark

    def _parse_event_body(self, df: DataFrame) -> DataFrame:
        """Parse the raw JSON event body into structured columns."""
        # Define the expected event body schema
        event_schema = T.StructType([
            T.StructField("event_id", T.StringType(), True),
            T.StructField("event_type", T.StringType(), True),
            T.StructField("event_timestamp", T.StringType(), True),
            T.StructField("source_system", T.StringType(), True),
            T.StructField("user_id", T.StringType(), True),
            T.StructField("session_id", T.StringType(), True),
            T.StructField("payload", T.StringType(), True),
            T.StructField("region", T.StringType(), True),
        ])

        return (
            df
            .withColumn("_parsed", F.from_json(F.col("body"), event_schema))
            .select(
                F.col("_parsed.event_id").alias("event_id"),
                F.col("_parsed.event_type").alias("event_type"),
                F.to_timestamp("_parsed.event_timestamp").alias("event_timestamp"),
                F.col("_parsed.source_system").alias("source_system"),
                F.col("_parsed.user_id").alias("user_id"),
                F.col("_parsed.session_id").alias("session_id"),
                F.col("_parsed.payload").alias("payload"),
                F.col("_parsed.region").alias("region"),
                F.col("_ingested_at").alias("_bronze_ingested_at"),
            )
        )

    def _apply_business_rules(self, df: DataFrame) -> DataFrame:
        """Apply business validation rules to mark records as valid/invalid."""
        return df.withColumn(
            "is_valid",
            F.col("event_id").isNotNull()
            & F.col("event_type").isNotNull()
            & F.col("event_timestamp").isNotNull()
            & F.col("event_timestamp").between(
                F.lit("2020-01-01").cast(T.TimestampType()),
                F.current_timestamp()
            )
        )

    def _deduplicate(self, df: DataFrame) -> DataFrame:
        """
        Deduplicate events by event_id, keeping the latest record
        (by _bronze_ingested_at) for each event_id.
        """
        from pyspark.sql.window import Window

        window = Window.partitionBy("event_id").orderBy(F.col("_bronze_ingested_at").desc())

        return (
            df
            .withColumn("_row_num", F.row_number().over(window))
            .filter(F.col("_row_num") == 1)
            .drop("_row_num")
        )

    def _add_silver_metadata(self, df: DataFrame) -> DataFrame:
        """Add Silver layer processing metadata."""
        return df.withColumn("_silver_processed_at", F.current_timestamp())

    def transform(
        self,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
    ) -> int:
        """
        Run the full Bronze → Silver transformation.

        Steps:
          1. Read Bronze batch (optionally filtered by time window)
          2. Parse event body JSON
          3. Apply business validation rules
          4. Deduplicate on event_id
          5. Run data quality checks (null rate, duplicate rate)
          6. Write to Silver via Delta MERGE (upsert)

        Returns: number of records written to Silver.
        """
        logger.info(f"Silver transformation started | window: {start_time} → {end_time}")

        # Step 1: Read Bronze
        from .bronze_ingestion import BronzeIngestion
        bronze = BronzeIngestion(self.config, spark=self._spark)
        bronze_df = bronze.read_batch(start_time=start_time, end_time=end_time)

        if bronze_df.rdd.isEmpty():
            logger.info("No new Bronze records to process. Skipping Silver run.")
            return 0

        # Step 2: Parse JSON body
        parsed_df = self._parse_event_body(bronze_df)

        # Step 3: Apply business rules
        validated_df = self._apply_business_rules(parsed_df)

        # Step 4: Deduplicate
        deduped_df = self._deduplicate(validated_df)

        # Step 5: Data quality checks
        quality_results = self._quality_checker.check_silver(deduped_df)
        if not quality_results["passed"]:
            raise ValueError(
                f"Silver data quality FAILED: {quality_results['failures']}. "
                "Aborting write to Silver to protect downstream consumers."
            )

        # Step 6: Add Silver metadata
        silver_df = self._add_silver_metadata(deduped_df)

        # Step 7: Write via Delta MERGE (idempotent upsert on event_id)
        record_count = silver_df.count()
        self._merge_to_silver(silver_df)

        logger.info(f"Silver transformation complete: {record_count} records merged to {self.config.silver_path}")
        return record_count

    def _merge_to_silver(self, new_df: DataFrame) -> None:
        """
        Upsert new_df into the Silver Delta table using MERGE.
        Idempotent: re-running with the same data produces the same result.
        """
        from delta.tables import DeltaTable

        new_df.createOrReplaceTempView("silver_updates")

        if DeltaTable.isDeltaTable(self.spark, self.config.silver_path):
            silver_table = DeltaTable.forPath(self.spark, self.config.silver_path)
            (
                silver_table.alias("target")
                .merge(
                    new_df.alias("source"),
                    "target.event_id = source.event_id"
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            # First run — create the Silver table
            (
                new_df
                .write
                .format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("event_type")
                .save(self.config.silver_path)
            )

    def optimize_silver(self) -> None:
        """Run Delta OPTIMIZE + Z-ORDER on the Silver table."""
        self.spark.sql(f"""
            OPTIMIZE delta.`{self.config.silver_path}`
            ZORDER BY ({', '.join(self.config.silver_zorder_cols)})
        """)
        logger.info(f"Silver OPTIMIZE + ZORDER completed on {self.config.silver_path}")
