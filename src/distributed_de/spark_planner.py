"""Apache Spark / Hadoop YARN / Fabric Spark cluster sizing & configuration advisor."""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from typing import Any, Dict


@dataclass
class SparkClusterPlan:
    input_dataset_gb: float
    worker_nodes: int
    cores_per_node: int
    ram_gb_per_node: int
    executor_cores: int
    executors_per_node: int
    total_executors: int
    executor_memory_gb: int
    executor_memory_overhead_gb: int
    shuffle_partitions: int
    target_file_size_mb: int
    spark_conf: Dict[str, str]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def recommend_spark_config(
    input_dataset_gb: float,
    worker_nodes: int = 4,
    cores_per_node: int = 8,
    ram_gb_per_node: int = 32,
    target_partition_mb: int = 128,
    enable_aqe: bool = True,
) -> SparkClusterPlan:
    """
    Compute production-grade Spark/YARN/Databricks/Fabric executor sizing:
      - Reserves 1 core/node for OS/YARN NodeManager daemon
      - Caps executor cores at 4–5 to prevent HDFS/OneLake I/O contention & GC pauses
      - Reserves 10% overhead + OS headroom from node RAM
      - Aligns `spark.sql.shuffle.partitions` to 128 MB HDFS/Parquet block size
    """
    usable_cores = max(1, cores_per_node - 1)
    executor_cores = min(5, max(2, usable_cores)) if usable_cores >= 4 else usable_cores
    executors_per_node = max(1, usable_cores // executor_cores)
    total_executors = max(1, worker_nodes * executors_per_node)

    usable_ram = max(2, ram_gb_per_node - max(2, int(ram_gb_per_node * 0.1)))
    ram_per_exec = max(2, usable_ram // executors_per_node)
    overhead_gb = max(1, int(math.ceil(ram_per_exec * 0.12)))
    heap_gb = max(1, ram_per_exec - overhead_gb)

    raw_parts = int(math.ceil((input_dataset_gb * 1024.0) / float(max(target_partition_mb, 32))))
    # Align shuffle partitions to a clean multiple of total parallel task slots
    total_slots = total_executors * executor_cores
    shuffle_partitions = max(total_slots, int(math.ceil(raw_parts / float(total_slots))) * total_slots)

    conf = {
        "spark.executor.instances": str(total_executors),
        "spark.executor.cores": str(executor_cores),
        "spark.executor.memory": f"{heap_gb}g",
        "spark.executor.memoryOverhead": f"{overhead_gb}g",
        "spark.sql.shuffle.partitions": str(shuffle_partitions),
        "spark.sql.adaptive.enabled": "true" if enable_aqe else "false",
        "spark.sql.adaptive.skewJoin.enabled": "true" if enable_aqe else "false",
        "spark.sql.adaptive.coalescePartitions.enabled": "true" if enable_aqe else "false",
        "spark.sql.autoBroadcastJoinThreshold": "67108864",  # 64 MB
        "spark.sql.files.maxPartitionBytes": str(target_partition_mb * 1024 * 1024),
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    }

    return SparkClusterPlan(
        input_dataset_gb=input_dataset_gb,
        worker_nodes=worker_nodes,
        cores_per_node=cores_per_node,
        ram_gb_per_node=ram_gb_per_node,
        executor_cores=executor_cores,
        executors_per_node=executors_per_node,
        total_executors=total_executors,
        executor_memory_gb=heap_gb,
        executor_memory_overhead_gb=overhead_gb,
        shuffle_partitions=shuffle_partitions,
        target_file_size_mb=target_partition_mb,
        spark_conf=conf,
    )
