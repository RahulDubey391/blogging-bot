---
title: Stop Spark Streaming OOMs: Scaling State Stores with RocksDB
published: true
tags: dataengineering, spark, architecture, devops
---

It is 3:15 AM on a Saturday, and your team's most critical streaming pipeline just flatlined. 🚨

The pipeline—a Spark Structured Streaming job calculating rolling aggregations across tens of millions of active IoT devices—ran smoothly for weeks. But during a sudden traffic surge, executor garbage collection pauses spiked from 400 milliseconds to nearly a minute. Executors dropped out one by one with the dreaded:

```text
java.lang.OutOfMemoryError: Java heap space
```

When Spark attempted to restart stages from the checkpoint, executors tried to deserialize the accumulated state back into JVM memory all at once. They crashed instantly on boot, locking you in a cascading OOM restart loop.

If you run stateful Spark Structured Streaming with high-cardinality keys, default in-memory state management is a ticking time bomb. Here is how to escape JVM heap constraints by offloading state to **RocksDB**.

---

### 🧠 Why In-Memory Defaults Collapse

By default, Spark uses the `HDFSBackedStateStoreProvider`. Despite its name, this store maintains the operational state entirely inside the **JVM heap memory**. Remote storage (S3, ADLS, HDFS) is only used to persist delta commits and write-ahead logs.

```
+-------------------------------------------------------------+
| Executor JVM (HDFSBackedStateStore)                         |
|   +-------------------------------------------------------+ |
|   | JVM Heap Memory                                       | |
|   |   [ Active Working State ] <--- High Object Overhead  | |
|   |   - 20M+ keys = Tens of GBs of live Java objects      | |
|   |   - Stop-The-World GC Pauses & OOM crash risks        | |
|   +-------------------------------------------------------+ |
+-------------------------------------------------------------+
                               |
                               v (Checkpoint Commits)
                [ Cloud Object Storage / HDFS ]
```

This architecture triggers three major bottlenecks:

1. **Object Overhead Inflation:** A raw 64-byte payload easily inflates to 300+ bytes in the JVM due to internal row wrappers and object headers.
2. **GC Pauses from Hell:** As millions of long-lived objects linger in Old Gen memory, garbage collectors freeze the JVM. Once a pause exceeds `spark.network.timeout`, the driver marks healthy executors as dead.
3. **The Recovery Wall:** When an executor crashes, the replacement must download and hydrate the full state snapshot into memory before processing a single event.

---

### 💡 The Solution: RocksDB State Store Provider

Introduced into open-source Spark from Databricks runtimes, `RocksDBStateStoreProvider` stores state off-heap. It uses an embedded, high-performance C++ key-value store backed by local disk (ideally fast local NVMe SSDs):

```
+-------------------------------------------------------------+
| Executor Process (RocksDBStateStore)                        |
|   +-------------------+    +------------------------------+ |
|   | JVM Heap          |    | Off-Heap Native Memory       | |
|   | (Lightweight task |    | - RocksDB MemTables          | |
|   |  processing only) |    | - Block Cache (LRU)          | |
|   +-------------------+    +------------------------------+ |
|                                            |                |
|                            +------------------------------+ |
|                            | Local Scratch Disk / NVMe    | |
|                            | - SST Files (Sorted State)   | |
|                            +------------------------------+ |
+-------------------------------------------------------------+
```

Because working state lives out of the JVM heap, GC pauses remain flat whether you track 10,000 keys or 100,000,000 keys. ⚡

---

### 🛠️ Step 1: Enabling RocksDB in Spark

Enabling RocksDB requires no code refactoring for your aggregations or stream-stream joins. You only need to set the state store provider configuration on your `SparkSession`:

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("IoT-Device-Metrics-Pipeline")
    # Switch provider to RocksDB
    .config(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
    )
    # Optional: Configure memory limits for native RocksDB allocations
    .config(
        "spark.sql.streaming.stateStore.rocksdb.blockCacheSizeMB", 
        "512"
    )
    .getOrCreate())
```

*(Note: Ensure your checkpoint directory is clean when switching providers. You cannot switch an existing state store format mid-flight without resetting state or replaying).* 

---

### 📌 Step 2: Implement Aggressive Event-Time Watermarking

Offloading state to RocksDB solves memory limits, but disk is not infinite. Without an explicit retention policy, local NVMe drives and cloud storage will eventually fill up. 

Always pair your stateful operators with `withWatermark()` to purge expired keys:

```python
from pyspark.sql.functions import col, from_json, window, avg
from pyspark.sql.types import StructType, StringType, DoubleType, TimestampType

schema = StructType() \
    .add("device_id", StringType()) \
    .add("metric_val", DoubleType()) \
    .add("event_timestamp", TimestampType())

streaming_df = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "broker:9092")
    .option("subscribe", "iot-telemetry")
    .load()
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
)

# Calculate a 10-minute rolling average with a 20-minute late data threshold
aggregated_df = (streaming_df
    .withWatermark("event_timestamp", "20 minutes")
    .groupBy(
        window(col("event_timestamp"), "10 minutes", "5 minutes"),
        col("device_id")
    )
    .agg(avg("metric_val").alias("average_metric"))
)

query = (aggregated_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "s3a://data-lake/checkpoints/iot-aggregates/")
    .start("s3a://data-lake/tables/iot-aggregates/")
)
```

💡 **Pro Tip:** Watermarking only purges state in `Append` or `Update` mode. In `Complete` mode, Spark keeps all historical keys perpetually.

---

### 🚀 Production Tuning Best Practices

1. **Allocate Sufficient Off-Heap Memory:** RocksDB allocations happen in native memory. When running on Kubernetes or YARN, increase memory overhead to avoid container kills (`OOMKilled`):
   ```bash
   --conf spark.executor.memoryOverhead=4g
   ```
2. **Fast Local Storage:** RocksDB writes SST files to local disk. Fast NVMe drives (`scratch` volumes) make checkpoint state reads orders of magnitude faster than standard network-attached disks.
3. **Monitor Checkpoint Metrics:** Keep an eye on `stateOperators` inside your streaming query progress logs. Track `memoryUsedBytes` and `commitTimeMs` across batches.

---

### Wrap-Up & Discussion

Switching from JVM-bound state storage to RocksDB lets you scale state size linearly with disk space rather than over-provisioning massive, expensive executor heaps.

Have you transitioned streaming workloads to RocksDB? What challenges have you run into with stateful aggregations or watermarks? Drop your experiences or questions in the comments below! 👇