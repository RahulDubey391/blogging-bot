# Mitigating Write Amplification in Iceberg CDC Pipelines with Dynamic Compaction

🚨 It is 3:15 AM, and the on-call PagerDuty alarm fires: our customer-facing analytics dashboard latency p99 has spiked from 850 milliseconds to 48 seconds. Upstream, our streaming ingestion engine is happily churning through 25,000 Change Data Capture (CDC) events per second from Postgres into Apache Iceberg, maintaining an end-to-end latency of under 45 seconds. 

The ingestion pipeline wasn't broken. In fact, it was running *too* well. 

Under the hood, our Merge-on-Read (MoR) Iceberg table had accumulated over 120,000 tiny positional delete files and small data files in less than six hours. Trino was practically melting trying to project delete bitmaps on hundreds of split files during query planning. We had avoided write amplification during ingestion only to pass an unbearable read amplification tax down to our query engine.

Here is how we solved positional delete bloat by implementing an automated, partition-aware dynamic compaction engine that maintained sub-minute ingestion SLAs while dropping query latencies back to sub-second levels.

---

## 🧠 The Mechanics: Equality vs. Positional Deletes in CDC

When handling CDC workloads (inserts, updates, deletes) in Iceberg, updating a record in place is impossible because Parquet files are immutable. Iceberg addresses this using two paradigms: **Copy-on-Write (CoW)** and **Merge-on-Read (MoR)**.

```
Copy-on-Write (CoW):
[Update Event] ──► Read 128MB File ──► Apply Update in Memory ──► Write NEW 128MB File
(Massive Write Amplification: 1 record change rewrites whole data file)

Merge-on-Read (MoR):
[Update Event] ──► Write 4KB Delta / Delete File ──► Done!
(Low Write Amplification, High Read Amplification at Query Time)
```

In high-throughput CDC pipelines, CoW is dead on arrival. Rewriting an entire 128MB Parquet file to update three columns in a single row creates catastrophic write amplification, quickly exhausting storage I/O and causing checkpoint timeouts.

MoR solves this by writing delete markers:

1. **Equality Deletes:** The writer emits a file stating: *"Delete any record where `user_id = 42`."* These are fast to produce (common in Apache Flink), but extremely expensive at read time because the query engine must perform dynamic hash-joins between data files and equality predicates across all matching partitions.
2. **Positional Deletes:** The writer determines the exact file path and ordinal row index of the row to be deleted: *"In file `part-001.parquet`, delete row 4,102."* 

Positional deletes are faster for query engines (like Trino or Spark) to process because they can be converted directly into roaring bitmaps to skip rows during scan phases. However, when streaming micro-batches append positional deletes every 30 seconds, you end up with an avalanche of small positional delete files (often stored as Avro or Parquet) pointing to the same base data files.

---

## ⚙️ Table Configuration: Tuning MoR for High Throughput

To balance ingestion throughput against query performance, configure your table properties to enforce positional deletes on write while keeping individual batch commits lightweight.

```sql
ALTER TABLE lakehouse.cdc.orders_stream SET TBLPROPERTIES (
    'format-version' = '2',
    'write.update.mode' = 'merge-on-read',
    'write.delete.mode' = 'merge-on-read',
    'write.merge.mode' = 'merge-on-read',
    'write.upsert.enabled' = 'true',
    'write.target-file-size-bytes' = '134217728', -- 128 MB target
    'write.delete.target-file-size-bytes' = '8388608', -- 8 MB delete files
    'history.expire.max-snapshot-age-ms' = '86400000' -- 24 hours
);
```

* `write.upsert.enabled = 'true'`: Automatically translates incoming CDC updates into an insert of the new row and a positional delete of the old row.
* `write.*.mode = 'merge-on-read'`: Prevents the writer from synchronously rewriting data files during continuous ingestion.

---

## 🛠️ The Architecture: Automated Partition-Aware Compaction

Leaving an MoR table uncompacted leads directly to performance degradation. To fix this, decouple your ingestion pipeline from your table optimization cycle:

```
[ CDC Stream (Kafka) ] ──► [ Spark / Flink Streaming ]
                                   │
                                   ▼ (MoR Writes: Data + Pos Deletes)
                       ┌─────────────────────────┐
                       │   Apache Iceberg Table   │
                       └─────────────────────────┘
                                   ▲
                                   │ (Periodic Dynamic Compaction)
                       [ PySpark Compactor Job ]
                       (Runs rewrite_data_files & rewrite_position_deletes)
```

Rather than running a naive, table-wide compaction that burns thousands of core-hours re-writing already-optimized partitions, target only **active partitions** and partitions with a **high delete-to-data file ratio**.

### The PySpark Compactor Implementation

The following production script dynamically identifies partitions modified within the last $N$ hours, compacts positional deletes, and merges fragmented data files using Iceberg's built-in system procedures:

```python
#!/usr/bin/env python3
from pyspark.sql import SparkSession
from datetime import datetime, timedelta

def build_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("Iceberg-Dynamic-Compactor") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.lakehouse.type", "glue") \
        .config("spark.sql.defaultCatalog", "lakehouse") \
        .getOrCreate()

def compact_cdc_table(spark: SparkSession, table_name: str, lookback_hours: int = 6):
    cutoff_time = datetime.utcnow() - timedelta(hours=lookback_hours)
    cutoff_str = cutoff_time.strftime("%Y-%m-%d %H:%M:%S")

    print(f"⚡ Identifying modified partitions for {table_name} since {cutoff_str}...")

    # Step 1: Discover actively mutated partitions from the Iceberg metadata table
    mutated_partitions_df = spark.sql(f"""
        SELECT DISTINCT partition.order_date
        FROM {table_name}.metadata_log_entries
        LATERAL VIEW explode(snapshot_id) AS s_id
        WHERE timestamp >= timestamp '{cutoff_str}'
    """).cache()

    # Alternatively, inspect files metadata directly
    partitions_to_compact = [
        row.order_date for row in spark.sql(f"""
            SELECT DISTINCT partition.order_date 
            FROM {table_name}.files 
            WHERE readable_metrics.order_date.max >= '{cutoff_time.strftime("%Y-%m-%d")}'
               OR record_count = 0 -- points to positional delete markers
        """).collect()
    ]

    for partition_val in partitions_to_compact:
        partition_filter = f"order_date = '{partition_val}'"
        print(f"🛠️ Compacting partition: {partition_filter}")

        # Step 2: Compact positional deletes first to minimize memory consumption during data file rewrite
        spark.sql(f"""
            CALL lakehouse.system.rewrite_position_delete_files(
                table => '{table_name}',
                where => '{partition_filter}'
            )
        """)

        # Step 3: Rewrite data files: Merge small files and bake deletes directly into base Parquet files
        spark.sql(f"""
            CALL lakehouse.system.rewrite_data_files(
                table => '{table_name}',
                strategy => 'binpack',
                where => '{partition_filter}',
                options => map(
                    'target-file-size-bytes', '134217728',         -- Target 128 MB
                    'min-file-size-bytes', '67108864',              -- Group files < 64 MB
                    'max-file-size-bytes', '201326592',             -- Group files > 192 MB
                    'delete-file-threshold', '2'                    -- Rewrite if 2+ delete files touch it
                )
            )
        """)

    print(f"🚀 Compaction completed successfully for {len(partitions_to_compact)} partitions.")

if __name__ == "__main__":
    spark = build_spark_session()
    compact_cdc_table(spark, "lakehouse.cdc.orders_stream", lookback_hours=12)
    spark.stop()
```

### Why Call `rewrite_position_delete_files` First?

Running `rewrite_data_files` directly on a partition burdened with thousands of tiny positional delete files forces Spark executors to cache, resolve, and broadcast millions of delete records simultaneously. This triggers heavy garbage collection overhead and potential `OutOfMemory` errors. 

Invoking `rewrite_position_delete_files` first squashes thousands of fragmented Avro/Parquet delete files into a few contiguous, ordered positional delete files. Subsequent data file rewrites can then perform clean linear scans against the consolidated delete lists.

---

## 📊 Performance Benchmarks: Read-Amplification in Trino

To validate this approach, we benchmarked a point-in-time aggregations query over a 7-day partition slice containing roughly 45 million active rows under continuous 1,500 upserts/sec ingestion load.

```sql
SELECT 
    customer_id, 
    COUNT(order_id) AS total_orders, 
    SUM(total_amount) AS revenue
FROM lakehouse.cdc.orders_stream
WHERE order_date BETWEEN DATE '2024-03-01' AND DATE '2024-03-07'
GROUP BY customer_id
ORDER BY revenue DESC
LIMIT 10;
```

Here are the results across different ingestion patterns executed on Trino 440:

| Metric | Copy-on-Write (Streaming) | Merge-on-Read (Uncompacted) | Merge-on-Read (Dynamic Compaction) |
| :--- | :--- | :--- | :--- |
| **Ingestion SLA / Lag** | > 15 mins (Failing) | **< 30 seconds** | **< 30 seconds** |
| **Trino Query Wall Time** | 1.84 sec | 42.10 sec | **1.12 sec** |
| **Total Split Count** | 142 splits | 6,830 splits | 158 splits |
| **Positional Delete Files**| 0 | 5,420 files | 0 (post-compaction) |
| **Bytes Read over Wire** | 18.2 GB | 64.7 GB | 19.1 GB |

Notice the difference: Uncompacted MoR suffered from massive split amplification—Trino spent over 70% of its query execution window just resolving delete vectors across fragmented S3 objects. Dynamic compaction brings read performance back in line with pure Copy-on-Write while preserving streaming ingestion SLAs.

---

## ⚠️ Common Pitfalls to Avoid

* **Snapshot Expiration Starvation:** Compacting files doesn't immediately delete old data from S3; it creates a new snapshot pointing to the newly consolidated files. If you do not run `expire_snapshots` on a schedule, your storage costs will balloon rapidly.
* **Concurrent Commit Conflicts:** If your compaction job attempts to rewrite a partition while your streaming engine is executing an update transaction that touches the same files, Iceberg will throw a `CommitFailedException`. Mitigate this by running compaction with `rewrite_data_files` targeting non-locked snapshot IDs or configuring retry validation policies (`commit.retry.num-retries`).
* **Compacting Active Ingestion Head:** Do not run compaction on data written in the last 15 minutes. Let micro-batches land cleanly, then target files that have settled past your minimum batch window.

---

## 📌 Key Takeaways

* **Merge-on-Read trades write amplification for read amplification:** MoR is required for high-frequency CDC to prevent cascading file rewrites, but it shifts the cost onto downstream query engines via positional delete overhead.
* **Decouple writes from optimizations:** Keep the ingestion pipeline focused strictly on fast MoR append transactions. Offload file consolidation to an asynchronous, partition-aware batch compactor.
* **Two-step compaction order matters:** Run `rewrite_position_delete_files` before calling `rewrite_data_files` to avoid executor OOMs caused by resolving too many loose delete records in Spark memory.
* **Filter with `delete-file-threshold`:** Don't waste compute rewriting clean Parquet files; instruct Iceberg to trigger compaction only on data files with a high ratio of associated delete files.
