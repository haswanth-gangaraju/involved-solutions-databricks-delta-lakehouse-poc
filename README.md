# Databricks Delta Lakehouse — Event Streaming Pipeline POC

**Role:** Senior Data Engineer — Involved Solutions
**Rate:** £375–450/day | Outside IR35 | 6 months | City of London, Hybrid

---

## Project Overview

Production-grade Databricks Lakehouse pipeline demonstrating the core technical requirements for the Involved Solutions Senior Data Engineer role:

- **Azure Event Hub → Spark Structured Streaming → Delta Lake** (Bronze/Silver/Gold medallion architecture)
- **Python pipeline library** with OOP design, modular components, and pytest coverage
- **dbt gold layer** transformations with testing and documentation
- **CI/CD** via GitHub Actions for automated pipeline validation and deployment
- **Data governance** via Delta Lake schema enforcement, data quality checks, and lineage tracking

---

## Architecture

```
Azure Event Hub
      │
      ▼ (Spark Structured Streaming — exactly-once)
┌─────────────────────────┐
│   BRONZE LAYER          │  Raw events — schema-on-read, append-only Delta
│   delta/bronze/events   │  No transformations, full event history retained
└─────────────┬───────────┘
              │ (PySpark batch processing)
              ▼
┌─────────────────────────┐
│   SILVER LAYER          │  Cleaned, typed, deduplicated events
│   delta/silver/events   │  Schema enforcement, null handling, SCD logic
└─────────────┬───────────┘
              │ (dbt transformations)
              ▼
┌─────────────────────────┐
│   GOLD LAYER            │  Business-ready aggregates, dimensional models
│   dbt models → Delta    │  Window functions, metrics, PostgreSQL sink
└─────────────────────────┘
```

---

## Features

| Feature | Implementation |
|---------|---------------|
| Streaming ingestion | Spark Structured Streaming from Azure Event Hub, exactly-once semantics |
| Delta Lake storage | Bronze/Silver/Gold with ACID transactions, time-travel, schema evolution |
| Checkpoint management | Streaming checkpoints, watermarking, late-arrival handling |
| Python OOP pipeline | Modular `PipelineConfig`, `BronzeIngestion`, `SilverTransformer` classes |
| Data quality | Great Expectations-style validation on Silver layer before promotion |
| dbt gold layer | Incremental models, window functions, metrics aggregation |
| CI/CD | GitHub Actions: lint → unit test → integration test → deploy |
| Performance tuning | Delta Z-ordering, partition strategy, adaptive query execution |

---

## Repository Structure

```
involved-solutions-databricks-delta-lakehouse-poc/
├── pipelines/
│   ├── config.py                  # Pipeline configuration dataclass
│   ├── bronze_ingestion.py        # Event Hub → Bronze Delta (streaming)
│   ├── silver_transformer.py      # Bronze → Silver (cleaning, typing, dedup)
│   └── data_quality.py            # Silver data quality checks
├── dbt_gold/
│   ├── dbt_project.yml            # dbt project config
│   └── models/gold/
│       ├── fct_events_hourly.sql  # Hourly event aggregation fact table
│       └── schema.yml             # dbt tests and documentation
├── tests/
│   ├── test_bronze_ingestion.py   # Unit tests for bronze pipeline
│   └── test_silver_transformer.py # Unit tests for silver transformer
├── .github/workflows/
│   └── ci-cd.yml                  # GitHub Actions CI/CD pipeline
├── requirements.txt
├── .gitignore
└── README.md
```

---

## Setup

```bash
pip install -r requirements.txt

# Set environment variables
export AZURE_EVENT_HUB_CONN_STR="Endpoint=sb://..."
export AZURE_EVENT_HUB_NAME="events-hub"
export DATABRICKS_HOST="https://your-workspace.azuredatabricks.net"
export DATABRICKS_TOKEN="dapi..."
export POSTGRES_URL="postgresql://user:pass@host:5432/analytics"
```

---

## Running the Pipeline

```python
from pipelines.config import PipelineConfig
from pipelines.bronze_ingestion import BronzeIngestion
from pipelines.silver_transformer import SilverTransformer

config = PipelineConfig(
    event_hub_conn_str="...",
    bronze_path="/delta/bronze/events",
    silver_path="/delta/silver/events",
    checkpoint_path="/checkpoints/bronze",
)

# Start streaming ingestion (Bronze)
bronze = BronzeIngestion(config)
stream_query = bronze.start_streaming()
stream_query.awaitTermination()

# Run Silver transformation (batch)
silver = SilverTransformer(config)
silver.transform()
```

---

## Key Technical Highlights

### Delta Lake Medallion Architecture
- **Bronze:** Raw append-only Event Hub events, schema-on-read, full history
- **Silver:** Cleaned, typed, deduplicated with schema enforcement and null handling
- **Gold (dbt):** Hourly aggregations, dimensional joins, metrics for analytics consumers

### Spark Structured Streaming
- Exactly-once semantics via Delta Lake's `forEachBatch` sink
- Checkpoint-based recovery for fault tolerance
- Event-time watermarking for late-arrival data handling

### Python OOP Pipeline Design
- `PipelineConfig` dataclass for typed, validated configuration
- `BronzeIngestion` class with `start_streaming()` and `read_batch()` interfaces
- `SilverTransformer` with pluggable data quality validation step

### Performance Tuning
- Delta Z-ordering on `event_timestamp` and `event_type` for partition pruning
- Adaptive query execution enabled for dynamic shuffle optimisation
- Broadcast joins for dimension enrichment on Silver → Gold path
