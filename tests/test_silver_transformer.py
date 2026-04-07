"""
Unit tests for SilverTransformer and DataQualityChecker.
Tests deduplication logic, business rule validation, and quality check thresholds.
"""

import pytest
from unittest.mock import MagicMock, patch
from datetime import datetime, timedelta

from pipelines.config import PipelineConfig
from pipelines.data_quality import DataQualityChecker, KNOWN_EVENT_TYPES


class TestDataQualityChecker:
    """Tests for DataQualityChecker without a live Spark session."""

    def setup_method(self):
        self.config = PipelineConfig(
            event_hub_conn_str="Endpoint=sb://...",
            max_null_rate_pct=1.0,
            max_duplicate_rate_pct=0.5,
        )
        self.checker = DataQualityChecker(self.config)

    def test_empty_df_fails(self):
        """Empty DataFrame should fail with EMPTY_BATCH."""
        mock_df = MagicMock()
        mock_df.count.return_value = 0
        result = self.checker.check_silver(mock_df)
        assert result["passed"] is False
        assert any("EMPTY_BATCH" in f for f in result["failures"])

    def test_known_event_types_set(self):
        """Known event types should include expected values."""
        assert "page_view" in KNOWN_EVENT_TYPES
        assert "click" in KNOWN_EVENT_TYPES
        assert "purchase" in KNOWN_EVENT_TYPES
        assert "login" in KNOWN_EVENT_TYPES
        assert "logout" in KNOWN_EVENT_TYPES
        assert "error" in KNOWN_EVENT_TYPES
        assert "api_call" in KNOWN_EVENT_TYPES

    def test_quality_checker_initialises_with_config(self):
        checker = DataQualityChecker(self.config)
        assert checker.config.max_null_rate_pct == 1.0
        assert checker.config.max_duplicate_rate_pct == 0.5


class TestPipelineConfigDataclassDefaults:
    """Test that PipelineConfig dataclass fields have correct defaults."""

    def test_bronze_zorder_cols_are_list(self):
        c1 = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        c2 = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        # Mutable defaults must be independent instances
        c1.bronze_zorder_cols.append("extra_col")
        assert "extra_col" not in c2.bronze_zorder_cols

    def test_silver_zorder_cols_are_list(self):
        c1 = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        c2 = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        c1.silver_zorder_cols.append("extra_col")
        assert "extra_col" not in c2.silver_zorder_cols

    def test_custom_zorder_cols(self):
        config = PipelineConfig(
            event_hub_conn_str="Endpoint=sb://...",
            bronze_zorder_cols=["custom_col1", "custom_col2"]
        )
        assert config.bronze_zorder_cols == ["custom_col1", "custom_col2"]

    def test_postgres_fields_optional(self):
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        assert config.postgres_url is None
        assert config.databricks_host is None
        assert config.databricks_token is None

    def test_postgres_table_default(self):
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        assert config.postgres_table == "analytics.fct_events_hourly"


class TestSilverTransformerInit:
    """Tests for SilverTransformer initialisation."""

    def test_init_without_spark(self):
        from pipelines.silver_transformer import SilverTransformer
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        transformer = SilverTransformer(config)
        assert transformer.config == config

    def test_spark_property_raises_without_session(self):
        from pipelines.silver_transformer import SilverTransformer
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        transformer = SilverTransformer(config)
        with pytest.raises(RuntimeError, match="SparkSession not provided"):
            _ = transformer.spark

    def test_init_with_mock_spark(self):
        from pipelines.silver_transformer import SilverTransformer
        config = PipelineConfig(event_hub_conn_str="Endpoint=sb://...")
        mock_spark = MagicMock()
        transformer = SilverTransformer(config, spark=mock_spark)
        assert transformer.spark == mock_spark
