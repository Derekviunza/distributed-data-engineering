"""Real PyArrow Parquet small-file compaction & row-group predicate pushdown benchmark."""

from __future__ import annotations

import tempfile
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Dict


@dataclass
class ParquetLayoutResult:
    total_rows: int
    fragmented_file_count: int
    compacted_file_count: int
    fragmented_scan_ms: float
    compacted_scan_ms: float
    speedup_factor: float
    fragmented_total_kb: float
    compacted_total_kb: float
    storage_reduction_pct: float
    filtered_row_count_match: bool

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def run_parquet_compaction_benchmark(
    num_small_files: int = 120,
    rows_per_small_file: int = 1000,
    target_region: str = "KE",
) -> ParquetLayoutResult:
    """
    Demonstrates real Hadoop/HDFS/OneLake Parquet small-file penalty vs. sorted/compacted
    row-group layout with PyArrow predicate pushdown (min/max statistics pruning).
    """
    import pyarrow as pa  # type: ignore
    import pyarrow.dataset as ds  # type: ignore
    import pyarrow.parquet as pq  # type: ignore

    regions = ["KE", "UG", "TZ", "RW", "AE", "UK", "DE", "US"]
    total_rows = num_small_files * rows_per_small_file

    with tempfile.TemporaryDirectory(prefix="parquet_bench_") as tmp:
        frag_dir = Path(tmp) / "fragmented"
        comp_dir = Path(tmp) / "compacted"
        frag_dir.mkdir()
        comp_dir.mkdir()

        # 1. Write N small unsorted Parquet files (simulating micro-batch ingestion without OPTIMIZE)
        all_ids = []
        all_regions = []
        all_vals = []
        for f_idx in range(num_small_files):
            base = f_idx * rows_per_small_file
            ids = list(range(base, base + rows_per_small_file))
            regs = [regions[(base + i) % len(regions)] for i in range(rows_per_small_file)]
            vals = [float((base + i) % 1000) * 1.25 for i in range(rows_per_small_file)]
            all_ids.extend(ids)
            all_regions.extend(regs)
            all_vals.extend(vals)
            tbl = pa.table({"event_id": ids, "region": regs, "metric_value": vals})
            pq.write_table(tbl, str(frag_dir / f"part-{f_idx:04d}.parquet"), compression="snappy")

        # 2. Write 1 compacted, region-sorted Parquet file (simulating Delta OPTIMIZE / ZORDER BY region)
        sorted_pairs = sorted(zip(all_regions, all_ids, all_vals), key=lambda x: x[0])
        comp_tbl = pa.table(
            {
                "event_id": [p[1] for p in sorted_pairs],
                "region": [p[0] for p in sorted_pairs],
                "metric_value": [p[2] for p in sorted_pairs],
            }
        )
        pq.write_table(
            comp_tbl,
            str(comp_dir / "part-compacted-0000.parquet"),
            compression="snappy",
            row_group_size=15_000,
        )

        # 3. Benchmark selective query scan (`region == target_region`)
        t0 = time.perf_counter()
        frag_ds = ds.dataset(str(frag_dir), format="parquet")
        frag_res = frag_ds.to_table(filter=ds.field("region") == target_region)
        frag_ms = (time.perf_counter() - t0) * 1000.0

        t1 = time.perf_counter()
        comp_ds = ds.dataset(str(comp_dir), format="parquet")
        comp_res = comp_ds.to_table(filter=ds.field("region") == target_region)
        comp_ms = (time.perf_counter() - t1) * 1000.0

        frag_bytes = sum(p.stat().st_size for p in frag_dir.glob("*.parquet"))
        comp_bytes = sum(p.stat().st_size for p in comp_dir.glob("*.parquet"))
        storage_red = ((frag_bytes - comp_bytes) / float(frag_bytes)) * 100.0 if frag_bytes > 0 else 0.0

        return ParquetLayoutResult(
            total_rows=total_rows,
            fragmented_file_count=num_small_files,
            compacted_file_count=1,
            fragmented_scan_ms=round(frag_ms, 2),
            compacted_scan_ms=round(comp_ms, 2),
            speedup_factor=round(frag_ms / max(comp_ms, 0.01), 2),
            fragmented_total_kb=round(frag_bytes / 1024.0, 1),
            compacted_total_kb=round(comp_bytes / 1024.0, 1),
            storage_reduction_pct=round(storage_red, 1),
            filtered_row_count_match=(frag_res.num_rows == comp_res.num_rows and comp_res.num_rows > 0),
        )
