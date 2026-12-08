from pyspark.sql import functions as F

dbutils.widgets.text("catalog_name", "streaming_demo")
dbutils.widgets.text("schema_name", "trading")

catalog = dbutils.widgets.get("catalog_name")
schema = dbutils.widgets.get("schema_name")

LANDING_BASE = f"/Volumes/{catalog}/{schema}/landing_zone"
CHK_BASE = f"/Volumes/{catalog}/{schema}/checkpoints"

# Read latest batch counterparty reference snapshot as a static DataFrame
cpty_ref_df = (
    spark.read.table(f"{catalog}.{schema}.bronze_counterparty_limits")
    .dropDuplicates(["cpty_id"])
    .select("cpty_id", "cpty_name", "tier", "max_notional_usd")
)

# Read Bronze trade stream incrementally
trades_stream = (
    spark.readStream.table(f"{catalog}.{schema}.bronze_trade_events")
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
    .toTable(f"{catalog}.{schema}.silver_enriched_trades")
)