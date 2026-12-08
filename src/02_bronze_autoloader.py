from pyspark.sql import functions as F

CHK_BASE = "/Volumes/streaming_demo/trading/checkpoints"
LANDING_BASE = "/Volumes/streaming_demo/trading/landing_zone"

# 1. Streaming Events -> Bronze Delta
raw_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{CHK_BASE}/bronze_trades_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(f"{LANDING_BASE}/stream_trades/")
    .select(
        "*",
        F.col("_metadata.file_path").alias("source_file_path"),
        F.col("_metadata.file_modification_time").alias("file_landed_ts"),
        F.current_timestamp().alias("bronze_ingested_ts")
    )
)

(
    raw_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHK_BASE}/bronze_trades_data")
    .trigger(availableNow=True)
    .toTable("streaming_demo.trading.bronze_trade_events")
)

# 2. Batch Reference Files -> Bronze Delta
raw_batch = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.schemaLocation", f"{CHK_BASE}/bronze_cpty_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(f"{LANDING_BASE}/batch_counterparties/")
    .select(
        "*",
        F.col("_metadata.file_path").alias("source_file_path"),
        F.current_timestamp().alias("bronze_ingested_ts")
    )
)

(
    raw_batch.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHK_BASE}/bronze_cpty_data")
    .trigger(availableNow=True)
    .toTable("streaming_demo.trading.bronze_counterparty_limits")
)