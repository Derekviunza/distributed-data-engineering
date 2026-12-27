# distributed-data-engineering

**Apache Spark, Hadoop/Parquet & Delta Lake Distributed Systems Benchmarks, Skew Mitigation, and Cluster Tuning Toolkit.**

A production-oriented Big Data engineering repository demonstrating distributed query optimization across **Apache Spark / PySpark**, **Hadoop/HDFS/OneLake Parquet layout**, **Databricks**, and **Microsoft Fabric Spark**:

1. **Hot-Key Join Skew Salting Benchmark (`skew_benchmark.py` & `pyspark_jobs/salted_skew_join.py`):**
   - Quantifies straggler task collapse under `65%` hot-key skew and proves `>80%` max-partition reduction with exact 1-to-1 join reconciliation (zero dropped or duplicated rows).
2. **Real Hadoop/OneLake Parquet Small-File Compaction & Predicate Pushdown Benchmark (`parquet_layout.py`):**
   - Uses real `pyarrow.parquet` datasets on disk to measure actual scan speedup and storage reduction from compacting and sorting fragmented micro-batch Parquet files (simulating `OPTIMIZE ... ZORDER BY` / V-Order).
3. **Spark / YARN / Fabric Cluster & Shuffle Partition Advisor (`spark_planner.py`):**
   - Computes optimal executor cores (avoiding HDFS/OneLake I/O contention), RAM + `memoryOverhead`, Kryo serialization, AQE flags, and 128 MB block-aligned `spark.sql.shuffle.partitions`.
4. **Production PySpark Medallion Reference Jobs (`pyspark_jobs/`):**
   - [`salted_skew_join.py`](pyspark_jobs/salted_skew_join.py) — Selective hot-key salting + AQE join job.
   - [`wearable_daily_agg_elt.py`](pyspark_jobs/wearable_daily_agg_elt.py) — High-volume synthetic wearable telemetry deduplication, dynamic partition overwrite idempotency, and Delta `OPTIMIZE ZORDER` + `VACUUM`.

---

## Quickstart

```bash
# 1. Run live skew-salting + PyArrow Parquet compaction benchmarks and write Markdown report
PYTHONPATH=src python -m distributed_de benchmark --rows 100000 --small-files 120 --out benchmarks/latest_benchmark.md

# 2. Generate optimal Spark/YARN/Fabric config for a 256 GB job on an 8-node cluster
PYTHONPATH=src python -m distributed_de plan-cluster --input-gb 256 --workers 8 --cores-per-node 16 --ram-gb-per-node 64

# 3. Run full automated unit tests
PYTHONPATH=src python -m unittest discover -s tests -v
```

See [`benchmarks/latest_benchmark.md`](benchmarks/latest_benchmark.md) for verified benchmark output.
