# Distributed Data Engineering — Reproducible Benchmark Results

## 1. Hot-Key Join Skew Salting (`100k` Rows, `65%` Hot-Key Skew, `32` Partitions)

| Metric | Naive Sort-Merge Join | Salted Join (`16` Buckets) | Improvement |
|---|---:|---:|---:|
| Max Partition Load (Straggler) | `66,470` rows | `5,602` rows | **`-91.6%`** |
| Skew Ratio (`max / median`) | `59.35x` | `1.88x` | Balanced |
| Exact 1-to-1 Reconciliation | — | `True` | Zero drops/dups |

## 2. Hadoop/OneLake Parquet Small-File Compaction & Predicate Pushdown (`pyarrow`)

| Metric | Fragmented (`120` Small Files) | Compacted & Sorted (`1` File) | Improvement |
|---|---:|---:|---:|
| Selective Scan Latency (`region='KE'`) | `1058.81 ms` | `13.79 ms` | **`76.76x` faster** |
| Storage Footprint (Snappy Parquet) | `1376.4 KB` | `694.2 KB` | **`-49.6%`** |
| Exact Filtered Row Parity | — | `True` | Verified |
