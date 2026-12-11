# Optimizing Trino Dynamic Filtering and MinMax Pruning on Iceberg Lakehouses

🚨 **A Lakehouse War Story:** It was 2:15 AM during a high-stakes anti-fraud incident. An analyst ran what should have been a surgical query: join our 40-billion-row `fact_order_events` table against a target list of 14 flagged merchant IDs. 

Instead of completing in five seconds, the query choked our 64-node Trino cluster. Worker CPU pinned at 100%, Amazon S3 GET requests spiked to tens of thousands per second, and Trino read nearly 4.2 TB of compressed Parquet data off object storage. The build side was a microscopic 14 rows, yet the probe side read almost the entire table.

The culprit? Dynamic filtering had failed silently, falling back to a brute-force scan.

Here is an architectural deep dive into how Trino and Apache Iceberg coordinate dynamic partition and file pruning at runtime, how to configure Puffin statistics to prevent plan miscalculations, and how to tune your Parquet storage layout so MinMax pruning actually fires.

---

## 🧠 Dynamic Filtering & MinMax Pruning: The Mechanics

Standard static partition pruning occurs during query planning: Trino inspects literal `WHERE` clauses (e.g., `WHERE event_date >= CURRENT_DATE - INTERVAL '7' DAY`), matches them against Iceberg snapshot metadata, and avoids scheduling splits for out-of-scope partitions.

In large-scale analytical joins (like star-schema or snowflake lookups), filtering criteria live inside another table:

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

At query planning time, Trino does not know which `merchant_id` values have `risk_tier = 'CRITICAL'`. Without dynamic filtering, it must plan a full scan of `fact_order_events`.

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
  (Scans only matched files)            (Bloom Filter / MinMax Range)
          │                                           │
┌──────────────────┐                         ┌──────────────────┐
│ Iceberg Scan     │◄────────────────────────┤ Build Pipeline   │
│ - Manifest Prune │                         │ Filter: CRITICAL │
│ - Parquet MinMax │                         └──────────────────┘
└──────────────────┘
```

With **Dynamic Filtering**:

1. **Build Phase:** Trino executes the build side (`dim_merchants WHERE risk_tier = 'CRITICAL'`) on worker nodes.
2. **Filter Synthesis:** The workers collect distinct join keys into a compact data structure—either a tuple domain (value set/min-max range) or a Bloom filter via the `DynamicFilterSourceOperator`.
3. **Distribution:** The coordinator broadcasts these runtime filters down to the split generation and scanning pipelines running for the probe side.
4. **Lakehouse Pruning:** 
   - **Iceberg Manifest Pruning:** Iceberg split enumeration compares the dynamic filter against the upper/lower bounds of data files stored in the manifest entries, discarding non-matching files *before scheduling splits*.
   - **Parquet Footer Pruning:** For scheduled splits, Trino passes the dynamic filter to the Parquet reader. The reader checks Parquet page-level and row-group-level statistics, completely bypassing physical disk/S3 reads for unaligned row groups.

---

## 🛠️ Production Configuration: Tuning Trino & Iceberg

Dynamic filtering fails if runtime thresholds are exceeded or if Iceberg split generation runs before the build side completes. You must tune both Trino's engine and the Iceberg catalog.

### 1. Catalog Configuration (`etc/catalog/iceberg.properties`)

```properties
# Enable dynamic filtering for Iceberg splits
iceberg.dynamic-filtering.wait-timeout=2s

# Maximum distinct values collected before falling back to Min/Max or dropping the filter
dynamic-filtering.max-per-driver-row-count=100000
dynamic-filtering.range-row-limit-per-driver=1000000

# Push down dynamic filters directly into Parquet readers
iceberg.parquet-predicate-pushdown.enabled=true
parquet.optimized-reader.enabled=true
```

> ⚡ **Crucial Setting:** `iceberg.dynamic-filtering.wait-timeout`. By default, if the build side is slow, split generation for the probe side starts immediately to avoid idle time. If your build table takes 1.5 seconds to compute, a `0s` wait timeout ensures zero dynamic filtering occurs. Set this between `1s` and `5s` for OLAP environments.

### 2. Generating Puffin Statistics for Cardinality Estimation

Trino’s Cost-Based Optimizer (CBO) must reliably identify which side of a join is the build side. If the optimizer incorrectly models a table's distinct values (NDV), it will place your billion-row fact table on the build side, blowing out memory and disabling dynamic filtering on the real probe table.

Apache Iceberg stores Theta Sketches in **Puffin** statistics files. Theta sketches allow Trino to compute set unions, intersections, and accurate NDVs without table scans.

Run stats collection on high-frequency join columns:

```sql
-- Compute column statistics and persist them to Puffin files
ANALYZE iceberg.analytics.fact_order_events 
WITH (
    columns = ARRAY['merchant_id', 'customer_id', 'order_status']
);

ANALYZE iceberg.analytics.dim_merchants 
WITH (
    columns = ARRAY['merchant_id', 'risk_tier']
);
```

To automate sketch generation on Iceberg write paths, enforce layout and metric collection properties in table DDL:

```sql
ALTER TABLE iceberg.analytics.fact_order_events SET PROPERTIES (
    'write.metadata.metrics.default' = 'truncate(16)',
    'write.metadata.metrics.column.merchant_id' = 'full',
    'write.parquet.page-size-bytes' = '1048576',      -- 1MB pages
    'write.parquet.row-group-size-bytes' = '134217728' -- 128MB row groups
);
```

---

## 🔍 Dissecting the Distributed Execution Plan

To diagnose dynamic filter operation, inspect `EXPLAIN (TYPE DISTRIBUTED)` and `EXPLAIN ANALYZE`.

Look for two primary operators:
1. `DynamicFilterSourceOperator`: In the build pipeline, capturing join keys.
2. `DynamicFilterConsumer`: In the Iceberg scan pipeline, receiving keys.

```text
Fragment 1 [SOURCE]
    Output layout: [order_id, amount, merchant_name]
    Output partitioning: SINGLE []
    - InnerJoin[("merchant_id" = "merchant_id_0")][$hashvalue, $hashvalue_1]
        │   Estimates: {rows: 2400 (120kB), cpu: 450.00M, memory: 12.00kB, network: 12.00kB}
        │   Dynamic filters: ("merchant_id_0" -> merchant_id)
        ├─ ScanFilterProject[table = iceberg:analytics.fact_order_events, dynamicFilters = {merchant_id = ("merchant_id_0" -> merchant_id)}]
        │      Estimates: {rows: 40000000000 (1.8TB), cpu: 1.8T, memory: 0B, network: 0B}
        │      LAYOUT: analytics.fact_order_events
        │      merchant_id := merchant_id:bigint:REGULAR
        │      amount := amount:double:REGULAR
        │      order_id := order_id:varchar:REGULAR
        └─ LocalExchange[HASH][$hashvalue_1] ("merchant_id_0")
           └─ RemoteSource[2] => [merchant_id_0:bigint, merchant_name:varchar, $hashvalue_2:bigint]

Fragment 2 [SOURCE]
    Output layout: [merchant_id_0, merchant_name, $hashvalue_3]
    - DynamicFilterSource[("merchant_id_0" -> merchant_id)]
        │   Estimates: {rows: 14 (700B), cpu: 700, memory: 0B, network: 0B}
        └─ ScanFilterProject[table = iceberg:analytics.dim_merchants]
               Estimates: {rows: 14 (700B), cpu: 700, memory: 0B, network: 0B}
               risk_tier := risk_tier:varchar:REGULAR
               Filter: (risk_tier = 'CRITICAL')
```

### What to Look For in `EXPLAIN ANALYZE`

When you execute with `EXPLAIN ANALYZE`, check the actual runtime metric output inside the scan operator:

```text
ScanFilterProject[table = iceberg:analytics.fact_order_events]
    Dynamic filters received: 1
    Rows Input: 12,450 (was 40,000,000,000)
    Input data: 1.42MB (was 1.82TB)
    Dynamic Filter Splits Processed: 42 / 42
```

If `Dynamic filters received` shows `0`, or `Rows Input` equals the un-pruned row count, your filter dropped at runtime.

---

## ⚠️ Common Pitfalls: Why MinMax Skips Fail

Even when Trino properly passes the dynamic filter, query performance can still tank if the storage layout prevents physical data skipping.

### 1. The Clustered Data Trap (Unsorted Ingestion)
Dynamic filtering relies on Iceberg manifest bounds and Parquet row-group statistics. If `merchant_id` values are randomly distributed across every single Parquet file, *every single file* will match the dynamic range:

```text
File 1: merchant_id min: 1, max: 99999999  <-- Contains 14 target IDs
File 2: merchant_id min: 2, max: 99999998  <-- Contains 14 target IDs
File 3: merchant_id min: 1, max: 100000000 <-- Contains 14 target IDs
```

No files are pruned! To unlock massive I/O reduction, sort or cluster your Iceberg tables by high-cardinality join keys:

```sql
-- Re-cluster existing historical data
ALTER TABLE iceberg.analytics.fact_order_events 
WRITE ORDERED BY merchant_id, event_timestamp;
```

With sorted ingestion, 99.8% of manifests and Parquet footers will report bounds that cleanly bypass the dynamic filter range.

### 2. Hash Joins Converted to Broadcast When Unintended
If Trino falls back to cross joins or non-replicated joins due to disabled cost-based joins, dynamic filtering rules change. Keep `join-distribution-type` set to `AUTOMATIC` in `config.properties`:

```properties
join-distribution-type=AUTOMATIC
join-reordering-strategy=COST_BASED
```

### 3. Exceeding Set Thresholds
If the build table outputs 100,001 rows and `dynamic-filtering.max-per-driver-row-count` is set to `100,000`, Trino degrades the filter to a simple `[min, max]` range. If the minimum is `1` and the maximum is `99,999,999`, the range filter matches almost every row group on the probe side, neutralizing pruning benefits.

---

## 📌 Key Takeaways

- **Bridge the Planning-Execution Gap:** Configure `iceberg.dynamic-filtering.wait-timeout` (1s–5s) to allow the build side to generate dynamic filters before probe split generation begins.
- **Maintain Accurate NDVs with Puffin:** Run `ANALYZE` regularly so Trino’s CBO leverages Theta Sketches for optimal join ordering, preventing large fact tables from becoming build sources.
- **Inspect Query Plans with Rigor:** Trace `DynamicFilterSourceOperator` and verify `dynamicFilters = {...}` inside your probe `ScanFilterProject` via distributed plans.
- **Align Data Layout with Access Patterns:** Dynamic filtering only converts to skipped I/O if data is physically clustered or sorted (`WRITE ORDERED BY`). Avoid randomized write distributions on join keys.
