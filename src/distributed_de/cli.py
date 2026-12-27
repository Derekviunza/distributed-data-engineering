"""CLI for running distributed Spark/Hadoop benchmarks and cluster sizing."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from .parquet_layout import run_parquet_compaction_benchmark
from .skew_benchmark import run_skew_benchmark
from .spark_planner import recommend_spark_config


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="dist-de",
        description="Apache Spark, Hadoop/Parquet & Delta Lake Distributed Engineering Benchmarks",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_bench = sub.add_parser("benchmark", help="Run skew-salting & Parquet compaction benchmarks.")
    p_bench.add_argument("--rows", type=int, default=100_000)
    p_bench.add_argument("--small-files", type=int, default=120)
    p_bench.add_argument("--out", default=None, help="Optional Markdown benchmark report output.")

    p_plan = sub.add_parser("plan-cluster", help="Recommend Spark/YARN/Fabric executor & shuffle configuration.")
    p_plan.add_argument("--input-gb", type=float, required=True)
    p_plan.add_argument("--workers", type=int, default=4)
    p_plan.add_argument("--cores-per-node", type=int, default=8)
    p_plan.add_argument("--ram-gb-per-node", type=int, default=32)

    args = parser.parse_args(argv)

    if args.cmd == "plan-cluster":
        plan = recommend_spark_config(
            input_dataset_gb=args.input_gb,
            worker_nodes=args.workers,
            cores_per_node=args.cores_per_node,
            ram_gb_per_node=args.ram_gb_per_node,
        )
        print(json.dumps(plan.to_dict(), indent=2))
        return 0

    if args.cmd == "benchmark":
        skew = run_skew_benchmark(total_rows=args.rows)
        pq = run_parquet_compaction_benchmark(num_small_files=args.small_files)
        plan = recommend_spark_config(input_dataset_gb=256.0, worker_nodes=8, cores_per_node=16, ram_gb_per_node=64)

        payload = {
            "skew_benchmark": skew.to_dict(),
            "parquet_compaction_benchmark": pq.to_dict(),
            "sample_256gb_spark_plan": plan.to_dict(),
        }

        if args.out:
            md = "\n".join(
                [
                    "# Distributed Data Engineering — Reproducible Benchmark Results",
                    "",
                    "## 1. Hot-Key Join Skew Salting (`100k` Rows, `65%` Hot-Key Skew, `32` Partitions)",
                    "",
                    "| Metric | Naive Sort-Merge Join | Salted Join (`16` Buckets) | Improvement |",
                    "|---|---:|---:|---:|",
                    f"| Max Partition Load (Straggler) | `{skew.naive_max_partition_rows:,}` rows | `{skew.salted_max_partition_rows:,}` rows | **`-{skew.straggler_reduction_pct:.1f}%`** |",
                    f"| Skew Ratio (`max / median`) | `{skew.naive_skew_ratio}x` | `{skew.salted_skew_ratio}x` | Balanced |",
                    f"| Exact 1-to-1 Reconciliation | — | `{skew.reconciliation_exact}` | Zero drops/dups |",
                    "",
                    "## 2. Hadoop/OneLake Parquet Small-File Compaction & Predicate Pushdown (`pyarrow`)",
                    "",
                    "| Metric | Fragmented (`120` Small Files) | Compacted & Sorted (`1` File) | Improvement |",
                    "|---|---:|---:|---:|",
                    f"| Selective Scan Latency (`region='KE'`) | `{pq.fragmented_scan_ms:.2f} ms` | `{pq.compacted_scan_ms:.2f} ms` | **`{pq.speedup_factor}x` faster** |",
                    f"| Storage Footprint (Snappy Parquet) | `{pq.fragmented_total_kb:.1f} KB` | `{pq.compacted_total_kb:.1f} KB` | **`-{pq.storage_reduction_pct:.1f}%`** |",
                    f"| Exact Filtered Row Parity | — | `{pq.filtered_row_count_match}` | Verified |",
                    "",
                ]
            )
            out_path = Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(md, encoding="utf-8")

        print(json.dumps(payload, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
