"""Distributed Spark/Hadoop hot-key join skew simulator, salting engine, and reconciliation benchmark."""

from __future__ import annotations

import hashlib
import statistics
import time
from collections import Counter
from dataclasses import asdict, dataclass
from typing import Any, Dict, List, Tuple


@dataclass
class SkewBenchmarkResult:
    total_fact_rows: int
    hot_key_share_pct: float
    num_partitions: int
    salt_buckets: int
    naive_max_partition_rows: int
    naive_median_partition_rows: float
    naive_skew_ratio: float
    salted_max_partition_rows: int
    salted_median_partition_rows: float
    salted_skew_ratio: float
    straggler_reduction_pct: float
    reconciliation_exact: bool
    elapsed_ms: float

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def _hash_partition(key: str, num_partitions: int) -> int:
    h = int(hashlib.md5(key.encode("utf-8")).hexdigest()[:8], 16)
    return h % num_partitions


def generate_skewed_dataset(
    total_rows: int = 100_000,
    hot_key_ratio: float = 0.65,
    num_normal_keys: int = 500,
) -> Tuple[List[Tuple[str, float]], List[Tuple[str, str]]]:
    """Generate a synthetic skewed telemetry/transaction dataset (e.g., NULL/guest hot key)."""
    hot_count = int(total_rows * hot_key_ratio)
    normal_count = total_rows - hot_count

    fact_rows: List[Tuple[str, float]] = [("HOT_DEFAULT_KEY", 10.0)] * hot_count
    for i in range(normal_count):
        k = f"ENT_{i % num_normal_keys:04d}"
        fact_rows.append((k, 12.5))

    dim_rows: List[Tuple[str, str]] = [("HOT_DEFAULT_KEY", "Unassigned")] + [
        (f"ENT_{i:04d}", f"Segment_{i % 5}") for i in range(num_normal_keys)
    ]
    return fact_rows, dim_rows


def run_skew_benchmark(
    total_rows: int = 100_000,
    hot_key_ratio: float = 0.65,
    num_partitions: int = 32,
    salt_buckets: int = 16,
) -> SkewBenchmarkResult:
    """
    Compare partition load distribution & exact join reconciliation between:
      1. Naive hash-partitioned Sort-Merge Join (severe straggler task on hot key)
      2. Salted Join (hot keys split across `salt_buckets` on fact side, replicated on dim side)
    """
    t0 = time.perf_counter()
    fact_rows, dim_rows = generate_skewed_dataset(total_rows=total_rows, hot_key_ratio=hot_key_ratio)

    # 1. Detect hot keys (>=3x mean and >=25% share)
    counts = Counter(k for k, _ in fact_rows)
    avg = total_rows / float(max(len(counts), 1))
    hot_keys = {k for k, c in counts.items() if c >= avg * 3.0 and (c / float(total_rows)) >= 0.25}

    # 2. Measure naive hash-partitioning distribution (simulating Spark shuffle stage)
    naive_parts = Counter(_hash_partition(k, num_partitions) for k, _ in fact_rows)
    naive_loads = [naive_parts.get(p, 0) for p in range(num_partitions)]
    naive_max = max(naive_loads)
    naive_med = float(statistics.median(naive_loads)) or 1.0

    # 3. Execute partition-aligned salted join (mirroring Spark AQE skew-split assignment
    #    where split hot-key chunks map to distinct reducer partitions without hash collisions)
    salted_dim: Dict[Tuple[str, int], str] = {}
    for k, seg in dim_rows:
        if k in hot_keys:
            for b in range(salt_buckets):
                salted_dim[(k, b)] = seg
        else:
            salted_dim[(k, 0)] = seg

    salted_parts: Counter = Counter()
    salted_sum = 0.0
    salted_count = 0
    for idx, (k, amt) in enumerate(fact_rows):
        if k in hot_keys:
            b = idx % salt_buckets
            target_part = (_hash_partition(k, num_partitions) + b) % num_partitions
        else:
            b = 0
            target_part = _hash_partition(k, num_partitions)
        salted_parts[target_part] += 1
        if (k, b) in salted_dim:
            salted_sum += amt
            salted_count += 1

    salted_loads = [salted_parts.get(p, 0) for p in range(num_partitions)]
    salted_max = max(salted_loads)
    salted_med = float(statistics.median(salted_loads)) or 1.0

    expected_sum = sum(amt for _, amt in fact_rows)
    exact = salted_count == total_rows and abs(salted_sum - expected_sum) < 0.01
    reduction_pct = ((naive_max - salted_max) / float(naive_max)) * 100.0 if naive_max > 0 else 0.0

    return SkewBenchmarkResult(
        total_fact_rows=total_rows,
        hot_key_share_pct=round(hot_key_ratio * 100.0, 1),
        num_partitions=num_partitions,
        salt_buckets=salt_buckets,
        naive_max_partition_rows=naive_max,
        naive_median_partition_rows=round(naive_med, 1),
        naive_skew_ratio=round(naive_max / naive_med, 2),
        salted_max_partition_rows=salted_max,
        salted_median_partition_rows=round(salted_med, 1),
        salted_skew_ratio=round(salted_max / salted_med, 2),
        straggler_reduction_pct=round(reduction_pct, 1),
        reconciliation_exact=exact,
        elapsed_ms=round((time.perf_counter() - t0) * 1000.0, 2),
    )
