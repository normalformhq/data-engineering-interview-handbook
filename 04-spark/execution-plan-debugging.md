# Debugging Apache Spark 3.5.5 Execution Plans

Read a Spark physical plan **bottom up** (leaf `Scan parquet` nodes execute first, root `HashAggregate` or `Project` executes last). Every `Exchange` node marks a stage boundary and a network + disk shuffle.

Four plan defects account for most production incidents and interview debugging prompts.

---

## 1. Missing Partition Pruning (`PartitionFilters: []`)

Suppose `fact_events` is a Parquet table partitioned by `event_date` (type `DATE`, 365 daily directories, 2.4 TB total), with an `event_ts` (`TIMESTAMP`) column stored inside each file. An analyst filters on `event_ts` without also constraining `event_date`.

### Broken Query and Plan

```sql
SELECT merchant_id, COUNT(*) AS event_cnt
FROM fact_events
WHERE event_ts >= TIMESTAMP '2026-01-01 00:00:00'
  AND event_ts <  TIMESTAMP '2027-01-01 00:00:00'
GROUP BY merchant_id;
```

```text
== Physical Plan ==
AdaptiveSparkPlan (7)
+- HashAggregate (6)
   +- Exchange (5)
      +- HashAggregate (4)
         +- Project (3)
            +- Filter (2)
               +- Scan parquet default.fact_events (1)


(1) Scan parquet default.fact_events
Output [2]: [merchant_id#12, event_ts#18]
Batched: true
Location: InMemoryFileIndex [s3://warehouse/fact_events]
PartitionFilters: []
PushedFilters: [IsNotNull(event_ts), GreaterThanOrEqual(event_ts,2026-01-01 00:00:00), LessThan(event_ts,2027-01-01 00:00:00)]
ReadSchema: struct<merchant_id:string,event_ts:timestamp>

(2) Filter
Input [2]: [merchant_id#12, event_ts#18]
Condition : ((isnotnull(event_ts#18) AND (event_ts#18 >= 2026-01-01 00:00:00)) AND (event_ts#18 < 2027-01-01 00:00:00))

(3) Project
Output [1]: [merchant_id#12]
Input [2]: [merchant_id#12, event_ts#18]

(4) HashAggregate
Input [1]: [merchant_id#12]
Keys [1]: [merchant_id#12]
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#25L]
Results [2]: [merchant_id#12, count#26L]

(5) Exchange
Input [2]: [merchant_id#12, count#26L]
Arguments: hashpartitioning(merchant_id#12, 200), ENSURE_REQUIREMENTS, [plan_id=41]

(6) HashAggregate
Input [2]: [merchant_id#12, count#26L]
Keys [1]: [merchant_id#12]
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#21L]
Results [2]: [merchant_id#12, count(1)#21L AS event_cnt#20L]

(7) AdaptiveSparkPlan
Output [2]: [merchant_id#12, event_cnt#20L]
Arguments: isFinalPlan=false
```

Look at `PartitionFilters: []`. Spark does not know the relationship between `event_ts` and the `event_date` directory layout, so it lists and opens files across all 365 historical directories (relying only on Parquet footer min/max `PushedFilters` inside every file).

### Fixed Query and Plan

Add an explicit half-open range predicate directly on the raw `event_date` partition column (keeping `event_ts` if you need exact sub-day or timezone boundaries):

```sql
SELECT merchant_id, COUNT(*) AS event_cnt
FROM fact_events
WHERE event_date >= DATE '2026-01-01'
  AND event_date <  DATE '2027-01-01'
GROUP BY merchant_id;
```

```text
== Physical Plan ==
AdaptiveSparkPlan (5)
+- HashAggregate (4)
   +- Exchange (3)
      +- HashAggregate (2)
         +- Scan parquet default.fact_events (1)


(1) Scan parquet default.fact_events
Output [1]: [merchant_id#12]
Batched: true
Location: InMemoryFileIndex [s3://warehouse/fact_events]
PartitionFilters: [isnotnull(event_date#19), (event_date#19 >= 2026-01-01), (event_date#19 < 2027-01-01)]
PushedFilters: []
ReadSchema: struct<merchant_id:string>

(2) HashAggregate
Input [1]: [merchant_id#12]
Keys [1]: [merchant_id#12]
Functions [1]: [partial_count(1)]
Aggregate Attributes [1]: [count#25L]
Results [2]: [merchant_id#12, count#26L]

(3) Exchange
Input [2]: [merchant_id#12, count#26L]
Arguments: hashpartitioning(merchant_id#12, 200), ENSURE_REQUIREMENTS, [plan_id=58]

(4) HashAggregate
Input [2]: [merchant_id#12, count#26L]
Keys [1]: [merchant_id#12]
Functions [1]: [count(1)]
Aggregate Attributes [1]: [count(1)#21L]
Results [2]: [merchant_id#12, count(1)#21L AS event_cnt#20L]

(5) AdaptiveSparkPlan
Output [2]: [merchant_id#12, event_cnt#20L]
Arguments: isFinalPlan=false
```

Now `PartitionFilters` lists the exact range bounds and the `Filter` node disappears completely. Only 2026 directories are listed and read.

Note on function-wrapped predicates like `YEAR(event_date) = 2026` or `date_trunc('month', event_ts)`: on driver-cached `InMemoryFileIndex`, Spark 3.5.5 *can* push deterministic single-column partition expressions into `PartitionFilters` and evaluate them against partition metadata on the driver, but wrapping columns in functions still defeats **Hive Metastore server-side partition pruning** (forcing full partition-metadata listing to the driver on tables with tens of thousands of partitions) and disables **Parquet `PushedFilters` min/max row-group skipping** on non-partition columns like `event_ts` or `amount`. Always write raw half-open ranges (`>=` and `<`).

---

## 2. Shuffle Skew (`SortMergeJoin` Straggler Tasks)

In a `SortMergeJoin`, Spark hashes the join key (`hash(merchant_id) % shuffle_partitions`) so identical keys meet on the same reduce task. If `merchant_id IS NULL` or one enterprise merchant (`merchant_id = 'm_mega'`) accounts for 70% of all clicks, 199 tasks finish in 4 seconds and task 142 runs for 18 minutes (or dies with `ExecutorLostFailure` / OOM).

### Skewed Plan Signature

```text
== Physical Plan ==
AdaptiveSparkPlan (17)
+- == Final Plan ==
   * Project (16)
   +- * SortMergeJoin Inner (15)
      :- * Sort (7)
      :  +- AQEShuffleRead (6)
      :     +- ShuffleQueryStage (5), Statistics(sizeInBytes=22.6 GiB)
      :        +- Exchange (4)
      :           +- * Filter (3)
      :              +- * ColumnarToRow (2)
      :                 +- Scan parquet default.fact_orders (1)
      +- * Sort (14)
         +- AQEShuffleRead (13)
            +- ShuffleQueryStage (12), Statistics(sizeInBytes=180.0 MiB)
               +- Exchange (11)
                  +- * Filter (10)
                     +- * ColumnarToRow (9)
                        +- Scan parquet default.dim_merchants (8)


(1) Scan parquet default.fact_orders
Output [3]: [order_id#1L, merchant_id#2, amount_cents#4L]
Batched: true
Location: InMemoryFileIndex [s3://warehouse/fact_orders]
PushedFilters: [IsNotNull(merchant_id)]
ReadSchema: struct<order_id:bigint,merchant_id:string,amount_cents:bigint>

(2) ColumnarToRow [codegen id : 1]
Input [3]: [order_id#1L, merchant_id#2, amount_cents#4L]

(3) Filter [codegen id : 1]
Input [3]: [order_id#1L, merchant_id#2, amount_cents#4L]
Condition : isnotnull(merchant_id#2)

(4) Exchange
Input [3]: [order_id#1L, merchant_id#2, amount_cents#4L]
Arguments: hashpartitioning(merchant_id#2, 200), ENSURE_REQUIREMENTS, [plan_id=101]

(5) ShuffleQueryStage
Output [3]: [order_id#1L, merchant_id#2, amount_cents#4L]
Arguments: 0

(6) AQEShuffleRead
Input [3]: [order_id#1L, merchant_id#2, amount_cents#4L]
Arguments: coalesced

(7) Sort [codegen id : 3]
Input [3]: [order_id#1L, merchant_id#2, amount_cents#4L]
Arguments: [merchant_id#2 ASC NULLS FIRST], false, 0

(8) Scan parquet default.dim_merchants
Output [2]: [merchant_id#20, tier#22]
Batched: true
Location: InMemoryFileIndex [s3://warehouse/dim_merchants]
PushedFilters: [IsNotNull(merchant_id)]
ReadSchema: struct<merchant_id:string,tier:string>

(9) ColumnarToRow [codegen id : 2]
Input [2]: [merchant_id#20, tier#22]

(10) Filter [codegen id : 2]
Input [2]: [merchant_id#20, tier#22]
Condition : isnotnull(merchant_id#20)

(11) Exchange
Input [2]: [merchant_id#20, tier#22]
Arguments: hashpartitioning(merchant_id#20, 200), ENSURE_REQUIREMENTS, [plan_id=112]

(12) ShuffleQueryStage
Output [2]: [merchant_id#20, tier#22]
Arguments: 1

(13) AQEShuffleRead
Input [2]: [merchant_id#20, tier#22]
Arguments: coalesced

(14) Sort [codegen id : 4]
Input [2]: [merchant_id#20, tier#22]
Arguments: [merchant_id#20 ASC NULLS FIRST], false, 0

(15) SortMergeJoin [codegen id : 5]
Left keys [1]: [merchant_id#2]
Right keys [1]: [merchant_id#20]
Join type: Inner
Join condition: None

(16) Project [codegen id : 5]
Output [3]: [order_id#1L, tier#22, amount_cents#4L]
Input [5]: [order_id#1L, merchant_id#2, amount_cents#4L, merchant_id#20, tier#22]

(17) AdaptiveSparkPlan
Output [3]: [order_id#1L, tier#22, amount_cents#4L]
Arguments: isFinalPlan=true
```

Spark UI task summary for the join stage makes skew unmistakable:

```text
Metric            Min     25th    Median   75th    Max
Duration          1.8 s   2.4 s   3.1 s    3.6 s   11 m 42 s
Shuffle Read      14 MB   18 MB   22 MB    25 MB   18.4 GB
Spill (Disk)      0 B     0 B     0 B      0 B     6.9 GB
```

### Fix Hierarchy (Cheapest to Most Invasive)

1. **Filter or isolate `NULL` keys first:** In an `INNER JOIN`, `NULL` never matches anyway (Spark inserts `isnotnull`, as above). In a `LEFT JOIN`, `NULL` keys from the left table all hash to one partition. Split `WHERE merchant_id IS NULL` out, join only non-null rows, and `UNION ALL` the null rows back with `NULL` dimension columns.
2. **Broadcast the small table:** If `dim_merchants` is small enough for executor memory (under 100-200 MB deserialized), `F.broadcast(dim_merchants)` eliminates both `Exchange hashpartitioning` shuffles and the `Sort` operators completely. Skew on the large side no longer concentrates on one join task.
3. **Let AQE skew join split the partition:** In Spark 3.5.5, `spark.sql.adaptive.skewJoin.enabled = true` (default) splits any shuffle partition that is BOTH larger than `skewedPartitionFactor * median_size` (default `5`) AND larger than `skewedPartitionThresholdInBytes` (default `256MB`) into sub-partitions, replicating the matching partition from the other side. When AQE skew join fires, the final plan marks the operator as `SortMergeJoin(skew=true)` above an `AQEShuffleRead` (`skewed` / `coalesced and skewed`).
4. **Manual key salting when AQE cannot help:** AQE skew join applies only to `SortMergeJoin` (and `ShuffledHashJoin` converted from it). It does **not** split skewed `HashAggregate` (`GROUP BY hot_key`) or skewed `Window` (`PARTITION BY hot_key`), and outer joins restrict which side can be split: in a `LEFT OUTER JOIN`, AQE splits skew on the left (preserved) side by replicating the right side, not on the right side (symmetrically for `RIGHT OUTER JOIN`), and splits neither side on a `FULL OUTER JOIN`. In those cases, salt the key manually:
   - **For joins:** Append a deterministic hash salt `0..N-1` to the fact key and explode/replicate the dimension side `N` times with `0..N-1` (or salt only known hot keys so normal keys avoid replication). See [examples/01_skew_salting_invariant.py](examples/01_skew_salting_invariant.py).
   - **For `GROUP BY`:** Run a two-stage aggregation: `GROUP BY (hot_key, salt)` first, then `GROUP BY hot_key` on the reduced partial sums/counts.

---

## 3. Join Strategy Selection (`BroadcastHashJoin` vs `SortMergeJoin` vs `BroadcastNestedLoopJoin`)

Spark picks physical join strategies in priority order for equi-joins and falls back sharply for non-equi joins.

| Physical Operator | When Spark Picks It | Network Cost | Failure Trap |
| --- | --- | --- | --- |
| `BroadcastHashJoin` | Equi-join; one side <= `10MB` threshold or `BROADCAST` hint | Driver broadcasts small side; zero shuffle on large side | Driver/executor OOM when compressed Parquet expands 10x in JVM memory |
| `SortMergeJoin` | Equi-join; both sides exceed broadcast threshold | Full shuffle + `Sort` on both sides | Straggler skew and sort disk spill |
| `ShuffledHashJoin` | `SHUFFLE_HASH` hint or `preferSortMergeJoin=false` with small build partitions | Full shuffle both sides; hash table on build side, no sort | Executor OOM on a skewed build partition |
| `BroadcastNestedLoopJoin` | Non-equi predicate (`BETWEEN`, `<`, `!=`, `OR`) | Broadcasts one side; nested-loop scan on every executor | Quadratic `O(N * M)` CPU stall with zero spill |

### The `BroadcastNestedLoopJoin` Trap (Point-in-Time / SCD2 Joins)

Joining `fact_orders` to `dim_customer_scd2` with a missing equality key or an `OR` condition forces `BroadcastNestedLoopJoin`:

```text
== Physical Plan ==
AdaptiveSparkPlan (5)
+- BroadcastNestedLoopJoin Inner BuildRight (4)
   :- Scan parquet default.fact_orders (1)
   +- BroadcastExchange (3)
      +- Scan parquet default.dim_customer_scd2 (2)


(1) Scan parquet default.fact_orders
Output [3]: [order_id#1L, customer_id#2L, ordered_at#3]
Batched: true
Location: InMemoryFileIndex [s3://warehouse/fact_orders]
PushedFilters: []
ReadSchema: struct<order_id:bigint,customer_id:bigint,ordered_at:timestamp>

(2) Scan parquet default.dim_customer_scd2
Output [3]: [customer_id#10L, effective_from#12, effective_to#13]
Batched: true
Location: InMemoryFileIndex [s3://warehouse/dim_customer_scd2]
PushedFilters: []
ReadSchema: struct<customer_id:bigint,effective_from:timestamp,effective_to:timestamp>

(3) BroadcastExchange
Input [3]: [customer_id#10L, effective_from#12, effective_to#13]
Arguments: IdentityBroadcastMode, [plan_id=94]

(4) BroadcastNestedLoopJoin
Join condition: ((ordered_at#3 >= effective_from#12) AND (ordered_at#3 < effective_to#13))

(5) AdaptiveSparkPlan
Output [6]: [order_id#1L, customer_id#2L, ordered_at#3, customer_id#10L, effective_from#12, effective_to#13]
Arguments: isFinalPlan=false
```

Always include an equality key (`ON f.customer_id = d.customer_id AND f.ordered_at >= d.effective_from AND f.ordered_at < d.effective_to`) so Spark executes a `BroadcastHashJoin` or `SortMergeJoin` on `customer_id` and evaluates the inequality only across the handful of version rows for that single customer. For pure range joins (like IP-range lookups with no entity key), bucket both sides by a shared coarse prefix or time bin so an equi-join key exists.

### Broadcast Sizing Warning

Parquet compression ratios of 5x to 10x mean a 30 MB Parquet table can occupy 250 MB+ in executor memory once materialized as a `HashedRelation`. Before raising `spark.sql.autoBroadcastJoinThreshold` above 50-100 MB, verify `spark.driver.memory`, `spark.executor.memory`, and `spark.sql.broadcastTimeout` (default `300s`). Never force `F.broadcast()` on an unbounded input table whose row count grows with traffic.

---

## 4. Executor Memory and Disk Spill (`Spill (Memory)` / `Spill (Disk)`)

Spill happens when an executor's execution memory pool fills during a `Sort`, `HashAggregate`, `SortMergeJoin`, or `Window` operator and Spark serializes in-memory buffers to local NVMe/EBS scratch disks.

- `Spill (Memory)` is the deserialized size of data in RAM before it was spilled.
- `Spill (Disk)` is the compressed, serialized size written to local disk.
- Seeing 20 GB of `Spill (Disk)` on a stage means executors are burning CPU on serialization/compression and saturating disk I/O, often 5x to 20x slower than an in-memory run.

### Common Plan Causes of Spill

1. **Wide rows dragged through a shuffle:** Selecting `SELECT *` (120 columns, including JSON blobs) before a `JOIN` or `GROUP BY` inflates shuffle buffers 10x. Project only needed columns immediately after the scan.
2. **Undersized `spark.sql.shuffle.partitions`:** The default `200` partitions works for ~20-40 GB of shuffle data. On a 2 TB shuffle, 200 partitions forces 10 GB per task, guaranteeing heavy disk spill on 8 GB executor cores. Target **128 MB to 256 MB per post-shuffle partition**:
   - Rule of thumb: `shuffle_partitions ~= total_shuffle_bytes / 128 MB`.
   - With AQE enabled, set `spark.sql.shuffle.partitions` high enough for the largest stage (for example, `2000` or `4000`) and let `spark.sql.adaptive.coalescePartitions.enabled = true` with `spark.sql.adaptive.advisoryPartitionSizeInBytes = 134217728` (128 MB) merge tiny partitions down automatically.
3. **`ObjectHashAggregate` fallback and `SortAggregate`:** Spark uses `HashAggregate` only for fixed-width mutable buffer types (integers, doubles, decimals). Typed imperative aggregates like `collect_list` and `collect_set` run in `ObjectHashAggregate`, which stores JVM objects in a hash map and falls back to sort-based aggregation once per-partition groups exceed `spark.sql.objectHashAggregate.sortBased.fallbackThreshold` (default `128`). Aggregations over variable-length non-imperative buffers such as `MIN`/`MAX` on `STRING` use `SortAggregate` directly, forcing a full sort before aggregating and spilling sooner.
4. **Unbounded `Window` without a partition key (`Exchange SinglePartition`):** Calling `ROW_NUMBER() OVER (ORDER BY event_ts)` without `PARTITION BY` inserts `Exchange SinglePartition`, pulling the entire dataset onto one executor core where it spills to disk or crashes with OOM.

### Quick Diagnostic Checklist Before Changing Cluster Hardware

Before asking for bigger executors in an interview, walk through these four plan checks in order:

1. Are `PartitionFilters` and `PushedFilters` populated on every `Scan parquet`?
2. Are unused columns pruned (`ReadSchema`) before the first `Exchange`?
3. Is max task shuffle read within ~2-3x of the median task (no skew)?
4. Is average shuffle read per task between ~64 MB and ~256 MB (not 5 GB per task, not 100 KB per task)?
