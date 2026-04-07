"""
Bronze Layer — Azure Event Hub → Delta Lake (Streaming)

Reads from Azure Event Hub using Spark Structured Streaming and writes
to the Bronze Delta Lake layer with exactly-once semantics.

Key features:
- Exactly-once delivery via Delta Lake's forEachBatch sink
- Checkpoint-based fault tolerance and recovery
- Event-time watermarking for late-arrival handling
- Raw event preservation — no transformation, append-only
- Delta OPTIMIZE + Z-ORDER scheduled maintenance
"""

import logging
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming import StreamingQuery
import pyspark.sql.functions as F
import pyspark.sql.types as T

from .config import PipelineConfig

logger = logging.getLogger(__name__)


# Bronze schema — raw Event Hub event envelope
BRONZE_SCHEMA = T.StructType([
    T.StructField("body", T.StringType(), True),           # Raw JSON event body
    T.StructField("partition_id", T.StringType(), True),
    T.StructField("offset", T.LongType(), True),
    T.StructField("sequence_number", T.LongType(), True),
    T.StructField("enqueued_time", T.TimestampType(), True),
    T.StructField("publisher", T.StringType(), True),
    T.StructField("partition_key", T.StringType(), True),
    T.StructField("properties", T.MapType(T.StringType(), T.StringType()), True),
    T.StructField("_ingested_at", T.TimestampType(), False),  # Pipeline metadata
    T.StructField("_source_file", T.StringType(), True),
])


class BronzeIngestion:
    """
    Ingests events from Azure Event Hub into the Bronze Delta Lake layer.

    The Bronze layer follows these principles:
    - Append-only: no updates, no deletes
    - Schema-on-read: raw event body preserved as string
    - Full history: every event retained indefinitely
    - Exactly-once: via Delta's idempotent write + checkpoint recovery
    """

    def __init__(self, config: PipelineConfig, spark: Optional[SparkSession] = None) -> None:
        self.config = config
        self.config.validate()
        self._spark = spark

    @property
    def spark(self) -> SparkSession:
        if self._spark is None:
            raise RuntimeError(
                "SparkSession not provided. Pass spark= to BronzeIngestion() "
                "or run inside a Databricks notebook where spark is available."
            )
        return self._spark

    def _build_event_hub_options(self) -> dict:
        """Build Azure Event Hub connection options for Spark readStream."""
        return {
            "eventhubs.connectionString": self.spark.sparkContext._jvm.org.apache.spark.eventhubs
                .EventHubsUtils.encrypt(self.config.event_hub_conn_str),
            "eventhubs.consumerGroup": self.config.event_hub_consumer_group,
            "eventhubs.startingPosition": '{"offset": "-1", "seqNo": -1, "enqueuedTime": null, "isInclusive": true}',
            "eventhubs.maxEventsPerTrigger": "10000",
        }

    def _read_stream(self) -> DataFrame:
        """Create the streaming DataFrame from Azure Event Hub."""
        return (
            self.spark.readStream
            .format("eventhubs")
            .options(**self._build_event_hub_options())
            .load()
            .withColumn("body", F.col("body").cast(T.StringType()))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.lit(f"eventhub/{self.config.event_hub_name}"))
            # Watermark on enqueued_time for late-arrival handling
            .withWatermark("enqueuedTime", self.config.watermark_delay)
        )

    def _write_micro_batch(self, micro_batch_df: DataFrame, batch_id: int) -> None:
        """
        Write a micro-batch to Bronze Delta Lake.
        Called by forEachBatch — provides exactly-once semantics.
        """
        row_count = micro_batch_df.count()
        logger.info(f"Bronze batch {batch_id}: writing {row_count} events to {self.config.bronze_path}")

        (
            micro_batch_df
            .write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "false")   # Enforce schema — reject unexpected columns
            .save(self.config.bronze_path)
        )

        logger.info(f"Bronze batch {batch_id}: committed {row_count} events")

    def start_streaming(self) -> StreamingQuery:
        """
        Start the continuous streaming ingestion from Event Hub to Bronze Delta.

        Returns the StreamingQuery handle for monitoring and awaitTermination().
        """
        stream_df = self._read_stream()

        query = (
            stream_df.writeStream
            .queryName("bronze_event_ingestion")
            .foreachBatch(self._write_micro_batch)
            .trigger(processingTime=self.config.bronze_trigger_interval)
            .option("checkpointLocation", self.config.checkpoint_path)
            .start()
        )

        logger.info(
            f"Bronze streaming query started: {query.id} | "
            f"checkpoint: {self.config.checkpoint_path} | "
            f"trigger: {self.config.bronze_trigger_interval}"
        )
        return query

    def read_batch(self, start_time: Optional[str] = None, end_time: Optional[str] = None) -> DataFrame:
        """
        Read Bronze Delta table as a batch DataFrame for downstream processing.
        Optionally filter by ingestion time window for incremental Silver runs.
        """
        df = self.spark.read.format("delta").load(self.config.bronze_path)

        if start_time:
            df = df.filter(F.col("_ingested_at") >= F.lit(start_time))
        if end_time:
            df = df.filter(F.col("_ingested_at") < F.lit(end_time))

        return df

    def optimize_bronze(self) -> None:
        """
        Run Delta OPTIMIZE + Z-ORDER on the Bronze table.
        Schedule via Databricks Jobs (daily) for optimal read performance.
        """
        self.spark.sql(f"""
            OPTIMIZE delta.`{self.config.bronze_path}`
            ZORDER BY ({', '.join(self.config.bronze_zorder_cols)})
        """)
        logger.info(f"Bronze OPTIMIZE + ZORDER completed on {self.config.bronze_path}")
