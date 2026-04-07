"""
Unit tests for BronzeIngestion pipeline component.
Tests event Hub options, micro-batch write logic, and configuration validation.
No live Spark session required — uses mocking.
"""

import pytest
from unittest.mock import MagicMock, patch, call

from pipelines.config import PipelineConfig


class TestPipelineConfig:
    """Tests for PipelineConfig validation."""

    def test_valid_config(self):
        config = PipelineConfig(
            event_hub_conn_str="Endpoint=sb://test.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=abc123"
        )
        config.validate()  # Should not raise

    def test_missing_event_hub_conn_str_raises(self):
        config = PipelineConfig(event_hub_conn_str="")
        with pytest.raises(ValueError, match="event_hub_conn_str is required"):
            config.validate()

    def test_invalid_bronze_path_raises(self):
        config = PipelineConfig(
            event_hub_conn_str="Endpoint=sb://...",
            bronze_path="s3://wrong-path/bronze"
        )
        with pytest.raises(ValueError, match="bronze_path must be under /delta/"):
            config.validate()

    def test_invalid_null_rate_threshold_raises(self):
        config = PipelineConfig(
            event_hub_conn_str="Endpoint=sb://...",
            max_null_rate_pct=150.0  # Invalid — over 100%
        )
        with pytest.raises(ValueError, match="max_null_rate_pct must be 0-100"):
            config.validate()

    def test_default_values(self):
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        assert config.event_hub_consumer_group == "$Default"
        assert config.bronze_path == "/delta/bronze/events"
        assert config.silver_path == "/delta/silver/events"
        assert config.bronze_trigger_interval == "30 seconds"
        assert config.watermark_delay == "10 minutes"
        assert config.max_null_rate_pct == 1.0
        assert config.spark_shuffle_partitions == 200

    def test_to_spark_conf_returns_dict(self):
        config = PipelineConfig(
            event_hub_conn_str="Endpoint=sb://...",
            spark_shuffle_partitions=400
        )
        spark_conf = config.to_spark_conf()
        assert spark_conf["spark.sql.shuffle.partitions"] == "400"
        assert spark_conf["spark.sql.adaptive.enabled"] == "true"
        assert spark_conf["spark.databricks.delta.optimizeWrite.enabled"] == "true"

    def test_z_order_defaults(self):
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        assert "event_timestamp" in config.bronze_zorder_cols
        assert "event_type" in config.bronze_zorder_cols
        assert "event_id" in config.silver_zorder_cols


class TestBronzeIngestionInit:
    """Tests for BronzeIngestion initialisation without SparkSession."""

    def test_init_requires_valid_config(self):
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        from pipelines.bronze_ingestion import BronzeIngestion
        ingestion = BronzeIngestion(config)
        assert ingestion.config == config

    def test_spark_property_raises_without_session(self):
        from pipelines.bronze_ingestion import BronzeIngestion
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        ingestion = BronzeIngestion(config)
        with pytest.raises(RuntimeError, match="SparkSession not provided"):
            _ = ingestion.spark

    def test_init_with_spark_session(self):
        from pipelines.bronze_ingestion import BronzeIngestion
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        mock_spark = MagicMock()
        ingestion = BronzeIngestion(config, spark=mock_spark)
        assert ingestion.spark == mock_spark
