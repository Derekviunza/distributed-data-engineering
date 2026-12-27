"""
Production PySpark Reference Job: Hot-Key Salted Join + Adaptive Query Execution (AQE).

Designed for Databricks, Apache Spark on YARN/Kubernetes, and Microsoft Fabric Spark Notebooks.
Mitigates severe join skew (e.g., NULL/guest customer keys or high-frequency wearable device IDs)
without replicating the entire dimension table.
"""

from __future__ import annotations

from typing import List


def run_salted_join_pyspark(
    spark,
    fact_df,
    dim_df,
    join_key: str = "entity_id",
    hot_keys: List[str] = ("HOT_DEFAULT_KEY",),
    salt_buckets: int = 16,
):
    from pyspark.sql import functions as F  # type: ignore

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

    hot_lit = list(hot_keys)

    # 1. Salt ONLY hot keys on the large fact DataFrame; leave normal keys on bucket 0
    salted_fact = fact_df.withColumn(
        "_salt",
        F.when(F.col(join_key).isin(hot_lit), F.floor(F.rand(seed=42) * salt_buckets).cast("int")).otherwise(F.lit(0)),
    )

    # 2. Explode ONLY hot keys across 0..salt_buckets-1 on the dimension DataFrame
    salted_dim = (
        dim_df.withColumn(
            "_salt_arr",
            F.when(
                F.col(join_key).isin(hot_lit),
                F.sequence(F.lit(0), F.lit(salt_buckets - 1)),
            ).otherwise(F.array(F.lit(0))),
        )
        .withColumn("_salt", F.explode("_salt_arr"))
        .drop("_salt_arr")
    )

    # 3. Join on composite (join_key, _salt) and drop helper column
    return salted_fact.join(salted_dim, on=[join_key, "_salt"], how="inner").drop("_salt")
