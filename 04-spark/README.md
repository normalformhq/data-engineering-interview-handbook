# 04. Apache Spark Execution Plans and Tuning

Senior and staff Spark interviews center on diagnosing slow jobs from Spark UI stage metrics and `EXPLAIN FORMATTED` physical plans. You are expected to trace what executors do across shuffles, identify why one stage stalls at 199/200 tasks, and apply a code or config change without breaking output correctness.

Everything in this chapter targets **Apache Spark 3.5.5** with Adaptive Query Execution (AQE) enabled (`spark.sql.adaptive.enabled = true`, the default since Spark 3.2).

## Execution Plan Diagnostic Matrix

| Symptom | Physical Plan / UI Signal | Root Cause | First Fix |
| --- | --- | --- | --- |
| Full table scan on dated query | `Scan parquet` with `PartitionFilters: []` | Filtering on non-partition timestamp (`event_ts`) without partition predicate (`event_date`) | Add explicit half-open range on raw partition column (`event_date >=` and `<`) |
| 199/200 tasks done, 1 straggler | `SortMergeJoin` or `HashAggregate`, max task > 10x median | Hot join/group key or `NULL` storm landing in one partition | Broadcast small side, enable AQE skew join, or salt hot key |
| Massive shuffle + slow join | Two `Exchange hashpartitioning` nodes feeding `SortMergeJoin` | Small dimension exceeds `10MB` default or lacks stats | Broadcast small side (`F.broadcast(dim)`) if it fits safely in memory |
| O(N*M) join explosion | `BroadcastNestedLoopJoin` or `CartesianProduct` | Non-equi join predicate (`BETWEEN`, `<`, `OR`) | Add an equi-join key (bucketed date/entity) or range-bucket join |
| Executor OOM or slow sort | Non-zero `Spill (Memory)` and `Spill (Disk)` in stage metrics | Wide rows, skewed partition, or too few shuffle partitions | Prune unused columns early, fix skew, size partitions to 128-256 MB |
| Tiny output files / slow listing | 200+ tasks each writing < 5 MB Parquet files | Uncoalesced post-shuffle write with default 200 partitions | Enable AQE coalesce or `repartition(n, partition_col)` before write |

## Deep Dive: Reading `EXPLAIN FORMATTED`

Spark's `df.explain("formatted")` prints a numbered physical operator tree followed by exact metadata for every node (`PartitionFilters`, `PushedFilters`, `ReadSchema`, join type, shuffle partitioning). Read [execution-plan-debugging.md](execution-plan-debugging.md) for annotated Spark 3.5.5 physical plans covering:

1. Broken partition pruning vs half-open partition range filters.
2. Shuffle skew in `SortMergeJoin`, what AQE skew splitting fixes automatically, and when manual key salting is still required.
3. Join strategy selection (`BroadcastHashJoin` vs `SortMergeJoin` vs `BroadcastNestedLoopJoin`) and broadcast memory limits.
4. Diagnosing and eliminating `Spill (Memory)` and `Spill (Disk)` on wide aggregations and window stages.

## Executable Proof: Skew Salting Correctness Invariant

Manual salting is easy to describe on a whiteboard and easy to get silently wrong in code. If you salt both sides of a join with `rand(0..N-1)` instead of salting the large fact side and replicating the small dimension `N` times, your join quietly drops roughly `(N - 1) / N` of all rows.

Run [examples/01_skew_salting_invariant.py](examples/01_skew_salting_invariant.py) (via `make test-python` or `make test`) to verify with assertions:

- An unsalted hash join on an 80% hot key concentrates > 80% of fact rows on a single partition.
- Salting both sides without dimension replication drops ~87.5% of rows (`N = 8`) and corrupts revenue totals.
- Salting the fact side `0..N-1` while replicating the dimension `N` times preserves 100% exact row counts and 100% exact revenue while cutting max partition load by ~`N`x.

## Official Apache Spark 3.5.5 References

- [Spark 3.5.5 SQL Performance Tuning](https://spark.apache.org/docs/3.5.5/sql-performance-tuning.html) (AQE, broadcast thresholds, skew join configs)
- [Spark 3.5.5 General Tuning Guide](https://spark.apache.org/docs/3.5.5/tuning.html) (memory management, serialization, GC)
- [Spark 3.5.5 Configuration Reference](https://spark.apache.org/docs/3.5.5/configuration.html)
