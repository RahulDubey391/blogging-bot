---
title: Solving Iceberg CDC Write Amplification with Dynamic Compaction
published: true
tags: dataengineering, python, architecture, opensource
---

🚨 It is 3:15 AM, and the on-call PagerDuty alert fires: your customer-facing analytics p99 latency just jumped from 850 milliseconds to 48 seconds. Upstream, your ingestion engine is happily streaming 25,000 Change Data Capture (CDC) events per second from Postgres into Apache Iceberg, maintaining an end-to-end commit latency under 45 seconds.

The pipeline isn't broken. In fact, it is running *too* fast.

Under the hood, your Merge-on-Read (MoR) Iceberg table accumulated over 120,000 tiny positional delete files in less than six hours. Trino or Spark is now melting trying to project delete bitmaps on hundreds of splits per query. You avoided write amplification during ingestion only to pass an unbearable read amplification tax down to your consumers.

Here is how to eliminate positional delete bloat by implementing partition-aware dynamic compaction while preserving sub-minute ingestion SLAs. ⚡

---

### 🧠 The Root Cause: Equality vs. Positional Deletes

When handling high-throughput CDC in Apache Iceberg, updating a row in place is impossible because Parquet files are immutable. Iceberg gives us two core patterns:

1. **Copy-on-Write (CoW):** Every update rewrites the entire Parquet data file. If you touch 1 record in a 128MB file, you rewrite 128MB. For streaming CDC, this causes catastrophic write amplification and storage I/O exhaustion.
2. **Merge-on-Read (MoR):** Ingestion writes lightweight delta/delete markers alongside data files, deferring the merge step until read time.

```
Merge-on-Read (MoR) CDC Flow:

[CDC Event] ──► Ingestion Engine (Flink/Spark)
                      │
                      ├──► Writes new records into data-001.parquet
                      └──► Emits positional delete: "file data-000.parquet, row 42"
```

Within MoR, writers produce either **equality deletes** or **positional deletes**:

* **Equality deletes** record predicates like `user_id = 42`. They are cheap to write but force query engines into expensive dynamic hash-joins across every data file in the table.
* **Positional deletes** specify the exact file path and row offset. Query engines love them because they parse directly into fast roaring bitmaps. However, appending positional deletes every 30 seconds creates thousands of tiny delete files referencing the same base files.

---

### ⚙️ Step 1: Tune Your Iceberg Table Properties

Before running compaction, configure your table properties to enforce positional deletes on write while keeping commit batches lightweight:

```sql
ALTER TABLE lakehouse.cdc.orders_stream SET TBLPROPERTIES (
    'format-version' = '2',
    'write.update.mode' = 'merge-on-read',
    'write.delete.mode' = 'merge-on-read',
    'write.merge.mode' = 'merge-on-read',
    'write.upsert.enabled' = 'true',
    'write.target-file-size-bytes' = '134217728',         -- 128 MB target
    'write.delete.target-file-size-bytes' = '8388608',    -- 8 MB delete files
    'history.expire.max-snapshot-age-ms' = '86400000'     -- 24 hours retention
);
```

Setting `write.upsert.enabled = 'true'` directs writers to match existing rows and produce positional delete markers rather than unbounded equality predicates.

---

### 🛠️ Step 2: Implement Targeted Compaction via Spark

Never run a global, naive `rewrite_data_files` on your entire table every hour. Full table compactions waste compute, compete for commit locks with your streaming writers, and can trigger transaction conflicts.

Instead, trigger a two-tiered compaction strategy:

1. **Compact Positional Deletes:** Merge small delete files together first.
2. **Bin-pack Data Files and Apply Deletes:** Merge positional deletes directly into new base Parquet files only for active partitions.

Here is a complete PySpark job demonstrating targeted partition compaction:

```python
from pyspark.sql import SparkSession
from datetime import datetime, timedelta

spark = SparkSession.builder \
    .appName("IcebergDynamicCompaction") \
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog") \
    .getOrCreate()

# Identify partitions modified in the last 4 hours
cutoff_time = (datetime.utcnow() - timedelta(hours=4)).strftime("%Y-%m-%d %H:%M:%S")

# 1. Compact small positional delete files first
spark.sql(f"""
    CALL lakehouse.system.rewrite_position_delete_files(
        table => 'lakehouse.cdc.orders_stream',
        options => map(
            'target-file-size-bytes', '8388608',
            'min-input-files', '5'
        )
    )
""")

# 2. Bin-pack data files and purge applied delete markers
spark.sql(f"""
    CALL lakehouse.system.rewrite_data_files(
        table => 'lakehouse.cdc.orders_stream',
        where => 'updated_at >= timestamp \'{cutoff_time}\'',
        strategy => 'binpack',
        options => map(
            'target-file-size-bytes', '134217728',
            'min-file-size-bytes', '33554432',
            'max-file-size-bytes', '268435456',
            'delete-file-threshold', '2'
        )
    )
""")
```

💡 **Key Setting:** The option `'delete-file-threshold', '2'` tells Iceberg to rewrite any data file that has 2 or more delete files pointing to it, even if the data file itself is already at the target file size (128MB). This eliminates read amplification at the root!

---

### 📌 Step 3: Prune Snapshots and Orphan Files

Once compaction completes, old snapshots and unreferenced delete files remain on object storage to support time travel. In heavy CDC pipelines, these files multiply quickly. Schedule regular maintenance runs to clean up metadata bloat:

```python
# Expire snapshots older than 1 day
spark.sql("""
    CALL lakehouse.system.expire_snapshots(
        table => 'lakehouse.cdc.orders_stream',
        older_than => TIMESTAMP '" + cutoff_time + "',
        retain_last => 5
    )
""")

# Remove unreferenced physical files
spark.sql("""
    CALL lakehouse.system.remove_orphan_files(
        table => 'lakehouse.cdc.orders_stream',
        older_than => TIMESTAMP '" + cutoff_time + "'
    )
""")
```

---

### 🚀 The Results

By decoupling ingestion from compaction:

* **Write SLAs:** Streaming ingestion maintained 30-to-45 second commit latency with zero I/O backpressure.
* **Delete File Count:** Pruned from 120,000+ tiny markers down to under 300 consolidated delete files.
* **Query Latency:** Trino dashboard queries dropped from a 48-second crawl back down to 720 milliseconds.

MoR gives you the write speed your CDC pipelines require. An automated, partition-aware compaction loop ensures you don't punish downstream queries for that speed.

---

💬 **How do you handle CDC compaction in your lakehouse? Are you running continuous micro-compaction or scheduled batch windows? Let's discuss in the comments!**