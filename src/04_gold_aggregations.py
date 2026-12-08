from pyspark.sql import functions as F

dbutils.widgets.text("catalog_name", "streaming_demo")
dbutils.widgets.text("schema_name", "trading")

catalog = dbutils.widgets.get("catalog_name")
schema = dbutils.widgets.get("schema_name")

LANDING_BASE = f"/Volumes/{catalog}/{schema}/landing_zone"
CHK_BASE = f"/Volumes/{catalog}/{schema}/checkpoints"

gold_desk_risk = (
    spark.read.table(f"{catalog}.{schema}.silver_enriched_trades")
    .groupBy(
        F.window("event_timestamp", "1 hour").alias("time_window"),
        "desk",
        "model_id"
    )
    .agg(
        F.count("event_id").alias("total_trades"),
        F.round(F.sum("notional_usd"), 2).alias("total_notional_usd"),
        F.round(F.sum("predicted_var_usd"), 2).alias("total_predicted_var_usd"),
        F.sum(F.when(F.col("limit_breach_flag"), 1).otherwise(0)).alias("limit_breach_count"),
        F.sum(F.when(~F.col("is_known_counterparty"), 1).otherwise(0)).alias("unmapped_cpty_count")
    )
    .select(
        F.col("time_window.start").alias("window_start"),
        F.col("time_window.end").alias("window_end"),
        "desk",
        "model_id",
        "total_trades",
        "total_notional_usd",
        "total_predicted_var_usd",
        "limit_breach_count",
        "unmapped_cpty_count",
        F.current_timestamp().alias("gold_updated_ts")
    )
)

(
    gold_desk_risk.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{catalog}.{schema}.gold_desk_risk_summary")
)