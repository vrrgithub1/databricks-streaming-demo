from pyspark.sql import functions as F

gold_desk_risk = (
    spark.read.table("streaming_demo.trading.silver_enriched_trades")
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
    .saveAsTable("streaming_demo.trading.gold_desk_risk_summary")
)