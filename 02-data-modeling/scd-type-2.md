# Slowly Changing Dimensions (SCD Type 2)

When a customer upgrades from `starter` to `pro`, overwriting their row in place (SCD Type 1) rewrites last quarter's revenue attribution. SCD Type 2 preserves point-in-time accuracy by storing one versioned row per attribute change, keyed by a surrogate key and bounded by a validity window.

## Schema Structure

```mermaid
erDiagram
    dim_customer_scd2 {
        BIGINT customer_sk PK
        INT customer_id
        TEXT tier
        TEXT region
        TIMESTAMPTZ effective_from
        TIMESTAMPTZ effective_to
        BOOLEAN is_current
    }

    fact_orders {
        BIGINT order_id PK
        BIGINT customer_sk FK
        INT customer_id
        TIMESTAMPTZ ordered_at
        NUMERIC order_amount
    }

    dim_customer_scd2 ||--o{ fact_orders : "versions customer over time"
```

When the ETL pipeline resolves `customer_sk` at load time, analytical queries can join directly on `fact_orders.customer_sk = dim_customer_scd2.customer_sk`. When backfilling late-arriving facts or joining raw facts that carry only the natural key `customer_id`, you must perform a point-in-time range join.

## Why Half-Open Intervals `[effective_from, effective_to)` Matter

Model every validity window as **inclusive on the start** and **exclusive on the end**:

- Version 1 (`starter`): `[2026-01-01 00:00:00Z, 2026-02-01 00:00:00Z)`
- Version 2 (`pro`): `[2026-02-01 00:00:00Z, NULL)` (active row)

Because `v1.effective_to` equals `v2.effective_from`, there is zero gap between versions and zero overlap.

### The Inclusive `BETWEEN` Overlap Bug

```sql
-- BUGGY: BETWEEN is inclusive on both endpoints.
-- An order placed at exactly 2026-02-01 00:00:00Z matches BOTH starter and pro rows.
SELECT
  d.tier,
  COUNT(*) AS order_count,
  SUM(f.order_amount) AS revenue
FROM fact_orders f
JOIN dim_customer_scd2 d
  ON d.customer_id = f.customer_id
 AND f.ordered_at BETWEEN d.effective_from AND COALESCE(d.effective_to, TIMESTAMPTZ 'infinity')
GROUP BY d.tier;
```

Subtracting 1 second or 1 microsecond (`2026-01-31 23:59:59`) to make `BETWEEN` work is fragile: high-resolution timestamps (`23:59:59.500Z`) fall into the gap and disappear from reports silently.

### The Safe Half-Open Point-in-Time Join

```sql
-- SAFE: Half-open [effective_from, effective_to) guarantees every timestamp matches at most one version.
SELECT
  d.tier,
  COUNT(*) AS order_count,
  SUM(f.order_amount) AS revenue
FROM fact_orders f
JOIN dim_customer_scd2 d
  ON d.customer_id = f.customer_id
 AND f.ordered_at >= d.effective_from
 AND f.ordered_at < COALESCE(d.effective_to, TIMESTAMPTZ 'infinity')
GROUP BY d.tier;
```

Alternatively, replace `COALESCE(d.effective_to, TIMESTAMPTZ 'infinity')` with `(f.ordered_at < d.effective_to OR d.effective_to IS NULL)` in engines that lack an `'infinity'` timestamp literal (such as MySQL or T-SQL).

## Incremental Load Rules

Two edge cases break SCD Type 2 `MERGE` / incremental load scripts in interviews:

1. **NULL-safe change detection:** Compare tracked attributes with `IS DISTINCT FROM` (or `NULL`-safe equality), never `<>`. If `region` changes from `NULL` to `'us-east'`, `old.region <> new.region` evaluates to `UNKNOWN` and silently skips the version update.
2. **Idempotency on reruns:** Running the same batch twice must expire zero additional rows and insert zero duplicate versions. Enforce a partial unique index `UNIQUE (customer_id) WHERE is_current` (or `effective_to IS NULL`) in databases that support it so a broken backfill fails loudly instead of creating two concurrent active rows.

## Executable Proof

- Local PostgreSQL 17 script (`make test`): [examples/01_scd2_point_in_time_overlap.sql](examples/01_scd2_point_in_time_overlap.sql) verifies both the `BETWEEN` double-count bug and the half-open fix.
- Browser sandbox (no install): [NormalForm SCD Type 2 Validator](https://www.normalform.io/tools/scd-type-2-validator)
