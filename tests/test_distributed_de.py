"""Unit tests for Spark skew salting, PyArrow Parquet compaction, and cluster planning."""

from __future__ import annotations

import unittest

from distributed_de.parquet_layout import run_parquet_compaction_benchmark
from distributed_de.skew_benchmark import run_skew_benchmark
from distributed_de.spark_planner import recommend_spark_config


class TestDistributedDataEngineering(unittest.TestCase):
    def test_skew_salting_cuts_straggler_and_reconciles_exactly(self) -> None:
        res = run_skew_benchmark(total_rows=50_000, hot_key_ratio=0.65, num_partitions=32, salt_buckets=16)
        self.assertTrue(res.reconciliation_exact)
        self.assertGreater(res.naive_skew_ratio, 20.0)
        self.assertLess(res.salted_skew_ratio, 4.0)
        self.assertGreater(res.straggler_reduction_pct, 75.0)

    def test_parquet_compaction_and_predicate_pushdown(self) -> None:
        res = run_parquet_compaction_benchmark(num_small_files=80, rows_per_small_file=500, target_region="KE")
        self.assertTrue(res.filtered_row_count_match)
        self.assertEqual(res.fragmented_file_count, 80)
        self.assertEqual(res.compacted_file_count, 1)
        self.assertGreater(res.speedup_factor, 1.5)
        self.assertGreater(res.storage_reduction_pct, 20.0)

    def test_spark_cluster_sizing_config(self) -> None:
        plan = recommend_spark_config(input_dataset_gb=256.0, worker_nodes=8, cores_per_node=16, ram_gb_per_node=64)
        self.assertLessEqual(plan.executor_cores, 5)
        self.assertGreaterEqual(plan.shuffle_partitions, 2048)
        self.assertEqual(plan.spark_conf["spark.sql.adaptive.skewJoin.enabled"], "true")
        self.assertEqual(plan.spark_conf["spark.serializer"], "org.apache.spark.serializer.KryoSerializer")


if __name__ == "__main__":
    unittest.main()
