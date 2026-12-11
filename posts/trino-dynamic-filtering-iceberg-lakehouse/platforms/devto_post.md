---
title: Turbocharge Trino on Iceberg: Dynamic Filtering and MinMax Pruning
published: true
tags: dataengineering, sql, opensource, architecture
---

🚨 **A Lakehouse War Story:** It was 2:15 AM during a high-stakes anti-fraud incident. An analyst ran what should have been a surgical query: join our 40-billion-row `fact_order_events` table against a target list of 14 flagged merchant IDs.

Instead of completing in five seconds, the query choked our 64-node Trino cluster. Worker CPU spiked to 100%, Amazon S3 GET requests surged to tens of thousands per second, and Trino read nearly 4.2 TB of compressed Parquet data from object storage. The build side was a microscopic 14 rows, yet the probe side scanned nearly the entire table!

The culprit? **Dynamic filtering failed silently**, falling back to an unpruned brute-force scan.

Let’s dive into how Trino and Apache Iceberg coordinate dynamic partition and file pruning at runtime, how to configure them properly, and how to structure your table layout so MinMax pruning actually fires. ⚡

---

### 🧠 Static Pruning vs. Dynamic Filtering

Standard static partition pruning happens strictly at query planning time. Trino inspects literal `WHERE` clauses, checks them against Iceberg snapshot metadata, and avoids scheduling splits for out-of-scope partitions:

```sql
-- Static pruning: Trino knows exactly which files to read at compile time
SELECT order_id, amount 
FROM iceberg.analytics.fact_order_events
WHERE event_date >= CURRENT_DATE - INTERVAL '7' DAY;
```

In real-world analytical workloads, filtering criteria almost always live inside another dimension table:

```sql
SELECT 
    f.order_id, 
    f.amount, 
    m.merchant_name
FROM iceberg.analytics.fact_order_events f
JOIN iceberg.analytics.dim_merchants m 
  ON f.merchant_id = m.merchant_id
WHERE m.risk_tier = 'CRITICAL';
```

During planning, Trino cannot know which `merchant_id` values match `risk_tier = 'CRITICAL'`. Without dynamic filtering, Trino must plan a full scan of `fact_order_events`. 😱

With **Dynamic Filtering**, Trino bridges runtime join results directly into split enumeration:

```
                    ┌────────────────────────┐
                    │       Hash Join        │
                    │  (Probe: fact_orders)  │
                    │  (Build: dim_merchants)│
                    └───────────▲────────────┘
                                │
          ┌─────────────────────┴─────────────────────┐
          │                                           │
     Probe Stream                                Dynamic Filter
(Scans only matched files)               (Tuple Domain / Bloom Filter)
          │                                           │
┌──────────────────┐                         ┌──────────────────┐
│ Iceberg Scan     │◄────────────────────────┤ Build Pipeline   │
│ - Manifest Prune │                         │ Filter: CRITICAL │
│ - Parquet MinMax │                         └──────────────────┘
└──────────────────┘
```

1. **Build Phase:** Trino executes the dimension scan (`dim_merchants WHERE risk_tier = 'CRITICAL'`) on worker nodes.
2. **Filter Synthesis:** The `DynamicFilterSourceOperator` collects distinct join keys into a compact tuple domain (min/max range or value set) or a Bloom filter.
3. **Coordinator Broadcast:** The runtime filter is broadcast to the probe side split enumerator.
4. **Lakehouse Pruning:**
   - **Manifest Pruning:** Iceberg compares the runtime filter against upper/lower bounds stored in manifest entries, pruning unneeded files *before scheduling splits*.
   - **Parquet Footer Pruning:** For scheduled splits, Trino feeds dynamic filters to the Parquet reader, bypassing unaligned row groups via footer statistics.

---

### 🛠️ Production Tuning: Trino Configuration

By default, if the build side takes even slightly longer to complete than initial split generation, Trino starts scanning the probe table without filters. To fix this, adjust your Trino coordinator and worker configurations in `config.properties`:

```properties
# Enable dynamic filtering for joins
enable-dynamic-filtering=true

# Dynamic filter collection thresholds
dynamic-filtering.service.max-cached-filters=1000
dynamic-filtering.small-partition-pruning-threshold=100

# Give the build side time to construct filters before scheduling probe splits
dynamic-filtering.wait-timeout=2000ms
```

In your Iceberg catalog configuration (`iceberg.properties`), ensure split pruning leverages runtime constraints:

```properties
connector.name=iceberg
iceberg.dynamic-filtering.wait-timeout=2000ms
iceberg.parquet-statistics-based-filter-pushdown=true
```

💡 *Tip:* Setting `dynamic-filtering.wait-timeout` between `1000ms` and `3000ms` stops the probe table from aggressively scheduling S3 reads before the build-side filter is collected.

---

### 📌 Iceberg Table Layout: Making MinMax Pruning Work

Dynamic filtering is only as fast as your storage metadata. If your files have overlapping min/max ranges, every file must still be opened.

To maximize file pruning, ensure data is physically sorted by commonly joined keys during ingestion or compaction:

```sql
-- Create table with sorted write order
ALTER TABLE iceberg.analytics.fact_order_events 
WRITE ORDERED BY merchant_id, event_time;

-- Or rewrite existing files using Iceberg's compaction procedure
ALTER TABLE iceberg.analytics.fact_order_events 
SET TBLPROPERTIES (
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.dict-size-bytes' = '2097152'
);
```

When `merchant_id` values are grouped together in distinct Parquet files, Iceberg manifests record non-overlapping `lower_bounds` and `upper_bounds`. If the dynamic filter passes `merchant_id IN (101, 102, 103)`, Trino discards 98% of your data files purely from metadata!

---

### 🚀 How to Verify with EXPLAIN ANALYZE

Run `EXPLAIN ANALYZE` on your join query to inspect runtime filter efficiency. Look for the `DynamicFilterSourceOperator` and verify probe-side split pruning:

```sql
EXPLAIN ANALYZE
SELECT count(*)
FROM fact_order_events f
JOIN dim_merchants m ON f.merchant_id = m.merchant_id
WHERE m.risk_tier = 'CRITICAL';
```

In the generated execution graph, check these two metrics:

1. **Build side:** Confirm `DynamicFilterSourceOperator` produces dynamic filters (e.g., `Dynamic filters: {merchant_id: TupleDomain[...]}`).
2. **Scan side:** Inspect `Dynamic filters applied` on the probe scan operator. If you see `Dynamic filters applied: [merchant_id]` and a tiny `Splits: queued / completed` count compared to total files, dynamic pruning worked successfully! 🎉

---

### 💬 Wrap Up

When dynamic filtering fires correctly, join performance transforms from cluster-crushing multi-terabyte S3 table scans into sub-second, metadata-directed split executions.

Have you configured dynamic filtering on your lakehouse? What timeouts or sorting patterns worked best for your workload? Drop your thoughts or questions in the comments below! 👇