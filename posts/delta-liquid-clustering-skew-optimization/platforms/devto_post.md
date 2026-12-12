---
title: Eliminate Data Skew in Streaming Pipelines with Liquid Clustering
published: true
tags: dataengineering, spark, architecture, database
---

🚨 It was 3:15 AM when the PagerDuty alarm tripped for our Tier-0 telemetry pipeline. A consumer-facing dashboard querying billions of events had degraded from snappy 800ms response times to timing out after five minutes. Simultaneously, our Structured Streaming sink started backing up, falling hours behind SLA.

The culprit? An architectural pattern built over a decade ago: **Hive-style physical partitioning** (`/date=2024-04-12/tenant_id=XYZ/`).

One enterprise tenant experienced a sudden 40x surge in telemetry volume, while thousands of smaller tenants generated a slow trickle. That high-volume tenant suffered massive partition skew, turning single-threaded Spark tasks into long-tail stragglers. Meanwhile, the low-volume tenants generated an avalanche of 40 KB Parquet files across thousands of subdirectories. Our metadata operations choked the Spark driver, and running manual `OPTIMIZE ... ZORDER BY` maintenance took longer than our ingestion cycle itself.

Here is how switching to **Delta Lake Liquid Clustering** eliminated our skew issues, pruned file fragmentation, and simplified our streaming architecture.

---

### 🧠 The Flaws of Static Partitioning

Traditional data lakes organize storage hierarchies to mirror logical query filters:

```text
s3://lakehouse/events/date=2024-04-12/tenant_id=tenant_A/part-0001.parquet
s3://lakehouse/events/date=2024-04-12/tenant_id=tenant_B/part-0002.parquet
```

While intuitive, this couples **physical layout** with **query patterns**, creating three massive bottlenecks in high-velocity pipelines:

1. **Small-File Explosions:** Streaming micro-batches (e.g., every 30 seconds) write files into every active partition directory. If 500 tenants are active across 24 hourly partitions, a single micro-batch scatters thousands of tiny files.
2. **The Cardinality Trap:** High-cardinality keys like `tenant_id` or `user_id` create directory path explosions. But picking low-cardinality keys like `date` forces queries to scan gigabytes of irrelevant tenant data.
3. **Rigid Layouts:** Want to switch your query pattern to cluster by `(region, event_type)`? Traditional partitioning requires rewriting petabytes of historical tables.

---

### 🛠️ Enter Liquid Clustering

Delta Lake Liquid Clustering replaces rigid directory structures with flexible, space-filling curve algorithms. Files are stored in a flat directory, and Delta Lake organizes records dynamically using specified clustering keys.

Crucially, Liquid Clustering is:
* ⚡ **Incremental:** Maintenance jobs only reorganize files that need layout optimization instead of re-clustering entire partitions.
* 🚀 **Write-Efficient:** Writers stream directly into the table without needing heavy shuffles or custom partitioning transforms.
* 💡 **Adaptive:** You can change your clustering keys via `ALTER TABLE` without rewriting historical data.

---

### 💻 Implementation Guide

#### 1. Defining the Clustered Table

Instead of `PARTITIONED BY`, use `CLUSTER BY` on columns frequently used in query filters:

```sql
-- Delta Lake 3.1+ / Databricks Runtime 13.3 LTS+
CREATE OR REPLACE TABLE telemetry_events (
    tenant_id STRING NOT NULL,
    event_timestamp TIMESTAMP NOT NULL,
    device_id STRING,
    payload STRING
)
USING DELTA
CLUSTER BY (tenant_id, event_timestamp);
```

#### 2. Streaming High-Velocity Writes

Because writes do not require partition-discovery shuffles, streaming ingestion runs significantly faster with standard append semantics:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TelemetryIngestion") \
    .getOrCreate()

stream_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "telemetry-events") \
    .load()

# Stream directly into the clustered Delta table
query = stream_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3://lakehouse/checkpoints/telemetry") \
    .toTable("telemetry_events")
```

#### 3. Running Incremental Optimization

Rather than scheduling full-table Z-Order jobs that burn cluster compute for hours, run an incremental `OPTIMIZE` command on a lightweight schedule:

```sql
-- Incrementally clusters newly ingested files without touching healthy clusters
OPTIMIZE telemetry_events;
```

Under the hood, Delta Lake inspects cluster-cube states and only groups unclustered or out-of-order files into target-sized objects (typically ~1 GB Parquet files).

#### 4. Evolving Clustering Keys on Demand

If query workloads change from tenant-specific queries to time-and-device analytics, you can redefine clustering keys instantly without data migration:

```sql
-- Updates metadata immediately; future OPTIMIZE commands apply the new layout
ALTER TABLE telemetry_events CLUSTER BY (device_id, event_timestamp);
```

---

### 📌 Hive Partitioning vs. Z-Order vs. Liquid Clustering

| Feature | Hive Partitioning | Z-Order By | Liquid Clustering |
| :--- | :--- | :--- | :--- |
| **Physical Organization** | Directory tree | Multi-dimensional curve within partition | Global Hilbert-like space curve |
| **Key Cardinality** | Low only (e.g., Date) | High or Low | High or Low |
| **Small File Prone** | Extremely high | Medium | Low |
| **Key Evolution** | Full table rewrite | Re-run full Z-Order | Metadata change (`ALTER TABLE`) |
| **Optimization Cost** | N/A (static) | Heavy compute (full partition scan) | Low compute (incremental write) |

---

### 🚀 Production Results

After migrating our clickstream tables to Liquid Clustering:

* **P99 Read Latency:** Dropped from >300s timeouts down to **420ms** due to precise file-level data skipping on `tenant_id`.
* **Write Performance:** Micro-batch trigger latency stabilized at under **12 seconds** since writers no longer manage deep directory fan-outs.
* **Storage Footprint:** Cut metadata file count by **78%**, dramatically reducing Spark driver memory pressure.

Liquid Clustering decouples physical object storage from logical access patterns—solving the streaming small-file problem while keeping point queries fast.

---

💬 **Over to you:** Are you still using Hive-style date partitioning for streaming sinks, or have you migrated to Liquid Clustering or Iceberg partition evolution? What challenges did you face? Let's discuss in the comments below!