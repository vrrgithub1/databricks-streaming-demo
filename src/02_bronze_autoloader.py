import dbutils
from pyspark.sql import functions as F

dbutils.widgets.text("catalog_name", "streaming_demo")
dbutils.widgets.text("schema_name", "trading")

catalog = dbutils.widgets.get("catalog_name")
schema = dbutils.widgets.get("schema_name")

# Use the widget variables dynamically instead of hardcoded strings
CHK_BASE = f"/Volumes/{catalog}/{schema}/checkpoints"
LANDING_BASE = f"/Volumes/{catalog}/{schema}/landing_zone"

# 1. Streaming Events -> Bronze Delta
raw_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHK_BASE}/bronze_trades_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(f"{LANDING_BASE}/stream_trades/")
    .select(
        "*",
        F.col("_metadata.file_path").alias("source_file_path"),
        F.col("_metadata.file_modification_time").alias("file_landed_ts"),
        F.current_timestamp().alias("bronze_ingested_ts")
    )
)

q_trades = (
    raw_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHK_BASE}/bronze_trades_data")
    .trigger(availableNow=True)
    .toTable(f"{catalog}.{schema}.bronze_trade_events")
)

# 2. Batch Reference Files -> Bronze Delta
raw_batch = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", f"{CHK_BASE}/bronze_cpty_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(f"{LANDING_BASE}/batch_counterparties/")
    .select(
        "*",
        F.col("_metadata.file_path").alias("source_file_path"),
        F.current_timestamp().alias("bronze_ingested_ts")
    )
)

q_cpty = (
    raw_batch.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHK_BASE}/bronze_cpty_data")
    .trigger(availableNow=True)
    .toTable(f"{catalog}.{schema}.bronze_counterparty_limits")
)

# Ensures Serverless compute waits for both Delta commits before triggering Silver
q_trades.awaitTermination()
q_cpty.awaitTermination()
