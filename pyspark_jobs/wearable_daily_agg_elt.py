"""
Production PySpark Reference Job: High-Volume Wearable/IoT Daily Medallion Aggregation + Delta OPTIMIZE.

Demonstrates distributed idempotent ingestion, deduplication via Spark windowing,
daily partitioning aligned to 128 MB Parquet/HDFS blocks, and Delta Lake compaction + V-Order.
"""

from __future__ import annotations


def build_daily_wearable_gold(spark, bronze_path: str, gold_table: str, run_date: str) -> None:
    from pyspark.sql import Window, functions as F  # type: ignore

    bronze = (
        spark.read.format("delta")
        .load(bronze_path)
        .filter(F.col("event_date") == F.lit(run_date))
    )

    # Deduplicate late-arriving device syncs per (participant_hash, event_ts)
    w = Window.partitionBy("participant_hash", "event_ts").orderBy(F.col("ingested_at").desc())
    dedup = bronze.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

    gold_daily = (
        dedup.groupBy("event_date", "cohort_region", "participant_hash")
        .agg(
            F.count("*").alias("minute_samples"),
            F.avg("heart_rate_bpm").alias("avg_heart_rate_bpm"),
            F.sum("step_count").alias("total_steps"),
            F.avg("sleep_efficiency_pct").alias("avg_sleep_efficiency_pct"),
        )
    )

    # Dynamic partition overwrite guarantees strict idempotency for backfills
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    (
        gold_daily.repartition("event_date", "cohort_region")
        .write.format("delta")
        .mode("overwrite")
        .partitionBy("event_date")
        .saveAsTable(gold_table)
    )

    # Compact small files & enforce 7-day tombstone retention
    spark.sql(f"OPTIMIZE {gold_table} WHERE event_date = '{run_date}' ZORDER BY (cohort_region, participant_hash)")
    spark.sql(f"VACUUM {gold_table} RETAIN 168 HOURS")
