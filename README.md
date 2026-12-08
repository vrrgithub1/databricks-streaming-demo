# Databricks Streaming & Batch Medallion Lakehouse

An end-to-end, event-driven data engineering pipeline built on **Databricks Serverless**, **Unity Catalog Managed Volumes**, **Auto Loader (`cloudFiles`)**, and **Delta Lake**. Demonstrates real-time trade execution & model risk telemetry alongside batch counterparty reference ingestion—with zero external cloud storage configuration required.

## Architecture Overview

1. **Data Generation (`01_data_generator.py`)**: Simulates streaming JSON trade & Value-at-Risk (VaR) inference micro-batches alongside batch CSV counterparty risk-limit snapshots into a Unity Catalog Managed Volume (`/Volumes/<catalog>/<schema>/landing_zone/`).
2. **Event-Driven Orchestration (`streaming_lakehouse_job.yml`)**: A Lakeflow Job configured with a **File Arrival Trigger** wakes up automatically when new files land in the Volume and executes the Medallion DAG.
3. **Bronze Layer (`02_bronze_autoloader.py`)**: Uses Databricks Auto Loader (`cloudFiles`) with RocksDB checkpointing, `addNewColumns` schema evolution, and `_metadata` file lineage capture to ingest both streaming JSON and batch CSV files concurrently into Delta tables.
4. **Silver Layer (`03_silver_transformations.py`)**: Deduplicates streaming events using event-time watermarks, performs a stream-static join against batch counterparty limits, and flags limit breaches and unmapped counterparties.
5. **Gold Layer (`04_gold_aggregations.py`)**: Produces hourly desk-level notional exposure, predicted VaR, and limit-breach summaries governed by Unity Catalog lineage and access controls.

## Quickstart Deployment

### 1. Run the setup SQL in your Databricks workspace

```sql
   CREATE CATALOG IF NOT EXISTS streaming_demo;
   CREATE SCHEMA IF NOT EXISTS streaming_demo.trading;
   CREATE VOLUME IF NOT EXISTS streaming_demo.trading.landing_zone;
   CREATE VOLUME IF NOT EXISTS streaming_demo.trading.checkpoints;
```

### 2. Deploy the Lakeflow Job and notebooks via Databricks Asset Bundles

```Bash
databricks bundle validate
databricks bundle deploy -t dev
```

### 3. Run 01_data_generator.py in your workspace

The File Arrival Trigger will automatically launch Streaming-Ingestion and propagate data through Bronze, Silver, and Gold.
