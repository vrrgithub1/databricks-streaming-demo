from pyspark.sql import functions as F

CHK_BASE = "/Volumes/streaming_demo/trading/checkpoints"

# Read latest batch counterparty reference snapshot as a static DataFrame
cpty_ref_df = (
    spark.read.table("streaming_demo.trading.bronze_counterparty_limits")
    .dropDuplicates(["cpty_id"])
    .select("cpty_id", "cpty_name", "tier", "max_notional_usd")
)

# Read Bronze trade stream incrementally
trades_stream = (
    spark.readStream.table("streaming_demo.trading.bronze_trade_events")
    .withColumn("event_timestamp", F.to_timestamp("event_ts"))
    .withWatermark("event_timestamp", "10 minutes")
    .dropDuplicates(["event_id"])
)

# Stream-Static Join + Data Quality & Risk Limit Evaluation
silver_enriched = (
    trades_stream.join(cpty_ref_df, on="cpty_id", how="left")
    .withColumn("is_known_counterparty", F.col("cpty_name").isNotNull())
    .withColumn(
        "limit_breach_flag",
        F.when(F.col("notional_usd") > F.col("max_notional_usd"), F.lit(True)).otherwise(F.lit(False))
    )
    .withColumn("silver_processed_ts", F.current_timestamp())
)

(
    silver_enriched.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHK_BASE}/silver_trades_data")
    .trigger(availableNow=True)
    .toTable("streaming_demo.trading.silver_enriched_trades")
)