# Data Pipeline and Storage Tradeoffs

Every pipeline component solves one bottleneck while introducing an operational failure mode. Strong system design answers trace how each choice behaves under hard deletes, 48-hour late mobile events, small-file accumulation, and retry storms, then specify the recovery path.

---

## 1. Ingestion: CDC vs Incremental Watermark vs Full Snapshot

| Dimension | Log-Based CDC (Debezium / WAL) | Incremental Watermark (`updated_at > max`) | Full Snapshot |
| --- | --- | --- | --- |
| **Hard deletes** | Captured from WAL/binlog | Missed without soft deletes | Captured by full diff |
| **Source DB load** | Minimal (sequential log read) | Needs `updated_at` index | High (run on read replica) |
| **Freshness** | Sub-second to seconds | Minutes to hourly | Daily (or hourly if small) |
| **Ops overhead** | High (WAL retention, slot lag, schema registry) | Low (one query + checkpoint) | Lowest |
| **Failure mode** | Stale slot fills primary disk and stalls OLTP | Clock skew or in-flight txns commit behind watermark | Replica lag or timeout past tens of GB |

### Practical Rule

- Use **full snapshots** for small dimension tables (< 10M rows) where simplicity beats incremental complexity.
- Use **incremental watermark pulls** only when rows are append-only or soft-deleted, `updated_at` is indexed and monotonic, and you apply a **lookback overlap** (for example, `updated_at >= last_watermark - INTERVAL '15 minutes'`) paired with downstream deduplication to catch in-flight transactions.
- Use **log-based CDC** for mutable core OLTP ledgers (orders, payments, accounts) where hard deletes, low latency, or audit history matter. Always pair CDC with replication-slot lag alerts and a documented re-snapshot runbook.

---

## 2. Event-Time Watermarks, Late Data, and Idempotent Backfills

Never aggregate business metrics by **processing time** (when the pipeline saw the row) unless you are measuring pipeline health itself. Mobile clients go offline in tunnels, payment webhooks retry 6 hours later, and upstream jobs stall.

```mermaid
flowchart LR
    Src["Event Stream<br/>(Out-of-Order)"] --> WM["Watermark Gate<br/>event_ts >= max_ts - L"]
    WM -->|"On-time"| Win["Stateful Window<br/>Aggregate"]
    WM -->|"Late > L"| Side["Late-Data Side Output<br/>(Object Storage)"]
    Win --> Sink["Serving Table<br/>(Hourly Partition)"]
    Side --> Backfill["Scheduled Reconciliation<br/>(Partition Overwrite)"]
    Backfill --> Sink
```

### Bounding State with Watermarks

A watermark `W = max_observed_event_ts - allowed_lateness` tells a streaming engine when a time window can close and evict its in-memory state.

- **Allowed lateness too small (e.g. 1 minute):** Late mobile events get dropped or routed to side output, forcing frequent batch reconciliation.
- **Allowed lateness too large (e.g. 7 days):** RocksDB / executor state grows linearly across 7 days of open windows, inflating checkpoint times and memory cost.
- **Production pattern (Lambda-lite / Kappa + reconciliation):** Keep the streaming watermark tight (15 minutes to 2 hours) for low-latency operational dashboards, route late arrivals to a side-output table, and run an idempotent daily batch partition overwrite over the last `N` days (for example, 3-day rolling lookback) for financial and executive reporting.

### Idempotent Write Strategies for Backfills

Re-running a failed DAG or backfilling 90 days must produce the exact same table state with zero duplicates. Never use blind `INSERT INTO ...` appends for mutable or retryable partitions.

| Write Strategy | How It Works | Strengths | Watch Out For |
| --- | --- | --- | --- |
| **Atomic partition overwrite** | Rebuild `dt = '2026-11-01'` and swap metadata (Delta `replaceWhere`, Iceberg `INSERT OVERWRITE` / `overwritePartitions`, BigQuery partition decorator) | Fastest bulk backfills; readers never see partial partitions | Must emit full partition; one late event rewrites the whole day |
| **Deterministic `MERGE`** | Match on idempotency key; update only if `src.updated_at >= tgt.updated_at` | Clean sparse late updates across many historical dates | CoW `MERGE` rewrites full Parquet files for 1 changed row; evaluate MoR |
| **Staging + atomic swap** | Write to `tbl__staging`, run grain checks, then swap pointer (Iceberg WAP) | Blocks bad data from reaching BI consumers | Doubles temporary storage during the build |

---

## 3. Open Lakehouse Formats (Iceberg / Delta) vs Managed Warehouse Tables

| Capability | Open Lakehouse (Iceberg / Delta on S3/GCS) | Managed Warehouse (Snowflake / BigQuery) |
| --- | --- | --- |
| **Storage ownership** | Parquet in your bucket; multi-engine reads (Spark, Trino, DuckDB, Flink) | Vendor-managed storage; open Iceberg export optional |
| **Compaction** | You schedule `rewrite_data_files` / `OPTIMIZE` to reach 128-512 MB files | Automatic background micro-partitioning and clustering |
| **Retention & vacuum** | You expire snapshots and run orphan cleanup (`VACUUM`) | Automatic time-travel and fail-safe policies |
| **Schema evolution** | Iceberg field IDs (safe rename/reorder); Delta column mapping | Instant native DDL (`ADD COLUMN`, rename) |
| **Partitioning** | Iceberg hidden partitioning evolves layout without rewriting history | BigQuery partition + cluster; Snowflake micro-partitions |

### Two Lakehouse Traps Interviewers Probe

1. **The small-file problem:** Streaming writers committing every 60 seconds across 50 partitions create `50 * 1,440 = 72,000` tiny Parquet files/day. Metadata planning slows down before compute even starts. Always run asynchronous compaction (target 128 MB to 512 MB files) and keep streaming micro-batch intervals realistic for the SLA.
2. **Copy-on-Write (CoW) vs Merge-on-Read (MoR):** CoW rewrites affected data files on every `UPDATE`/`DELETE` (fast reads, slower frequent upserts). MoR writes lightweight positional/equality delete files on write and merges them at read time (fast CDC upserts, slower reads until compaction folds deletes in). Pick CoW for daily batch analytics and MoR + frequent compaction for high-churn CDC tables.

---

## 4. Multi-Tenant Metrics Without Double Counting on Retries

At-least-once delivery is the realistic baseline across webhooks, Kafka consumers, and Airflow retries. "Exactly-once" end-to-end requires idempotency at the **sink grain**, not just Kafka producer flags.

```mermaid
flowchart TD
    Prod["Producers<br/>(At-Least-Once)"] --> Raw["Immutable Raw Log<br/>(Append-Only)"]
    Raw --> Dedup["Deterministic Dedup<br/>(event_id / SHA-256 Key)"]
    Dedup --> Silver["Canonical Fact Table<br/>(Unique Event Grain)"]
    Silver --> Rollup["Idempotent Rollup<br/>(Atomic Partition Overwrite)"]
    Rollup --> Gold["Multi-Tenant Metrics Table<br/>(tenant_id, metric_date)"]
```

### Design Invariants for Exact Multi-Tenant Counts

1. **Keep raw immutable, deduplicate in silver:** Never mutate the raw landing zone. Assign or derive a deterministic `idempotency_key` (producer `event_id`, or `SHA-256(json([tenant_id, entity_id, event_type, event_ts]))`) and deduplicate with a deterministic tie-breaker (`ROW_NUMBER() OVER (PARTITION BY tenant_id, idempotency_key ORDER BY ingested_at ASC, raw_offset ASC) = 1`).
2. **Isolate noisy tenants against skew:** In a multi-tenant pipeline where 1 enterprise tenant generates 40% of events, avoid partitioning physical storage by `tenant_id` (creates thousands of tiny files for small tenants and one giant directory for the big tenant). Partition by `event_date` and **cluster / Z-order** by `(tenant_id, event_ts)` so per-tenant queries prune row groups without file explosion.
3. **Never incrementally add (`total = total + delta`) on retryable batches:** Incremental counters double-count whenever a task retries halfway through. Compute tenant rollups from the deduplicated silver partition and write the gold partition via atomic partition overwrite (`tenant_id, metric_date` grain).
4. **Enforce an automated grain check before publish:** Assert `SELECT tenant_id, metric_date FROM gold_staging GROUP BY tenant_id, metric_date HAVING COUNT(*) > 1` returns zero rows (portable across all SQL engines, unlike tuple `COUNT(DISTINCT (a, b))`), and compare total revenue against the silver fact table within `0.00` tolerance before swapping the partition live.
