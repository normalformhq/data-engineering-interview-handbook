# SQL Dialect Traps Across 8 Engines

Switching between an analytical warehouse (Snowflake, BigQuery, DuckDB, Spark SQL) and a transactional database (PostgreSQL, MySQL, T-SQL, Oracle) causes repeatable bugs under interview time pressure. This reference compares the six traps that break queries most often.

## 8-Dialect Comparison Matrices

### Transactional / OLTP Engines

| Behavior | PostgreSQL | MySQL | T-SQL | Oracle |
| --- | --- | --- | --- | --- |
| **`ORDER BY col DESC` NULLs** | `NULLS FIRST` | `NULLS LAST` | `NULLS LAST` | `NULLS FIRST` |
| **Supports `NULLS FIRST / LAST`** | Yes | No | No | Yes |
| **Integer division (`1 / 2`)** | `0` (int) | `0.5000` (`DECIMAL`) | `0` (int) | `0.5` (`NUMBER`) |
| **Zero-safe division** | `a / NULLIF(b, 0)` | `a / 0` returns `NULL` in `SELECT`; `NULLIF(b, 0)` | `a / NULLIF(b, 0)` | `a / NULLIF(b, 0)` |
| **`QUALIFY` clause** | No (use CTE) | No (use CTE) | No (use CTE) | No (use CTE) |
| **Day difference (`start` to `end`)** | `end_d - start_d` | `DATEDIFF(end_d, start_d)` | `DATEDIFF(day, start_d, end_d)` | `end_d - start_d` |
| **Multi-col `COUNT(DISTINCT a, b)`** | No (use CTE) | Yes (skips any NULL) | No (use CTE) | No (use CTE) |
| **`GROUP BY` aliases / `ALL`** | Simple aliases; `ALL`: No | Aliases: Yes; `ALL`: No | Aliases: No; `ALL`: No | Aliases: 23ai+; `ALL`: No |

### Analytical / Warehouse Engines

| Behavior | DuckDB | Snowflake | BigQuery | Spark SQL |
| --- | --- | --- | --- | --- |
| **`ORDER BY col DESC` NULLs** | `NULLS LAST` | `NULLS FIRST` | `NULLS LAST` | `NULLS LAST` |
| **Supports `NULLS FIRST / LAST`** | Yes | Yes | Yes | Yes |
| **Integer division (`1 / 2`)** | `0.5` (`DOUBLE`) | `0.500000` (`NUMBER`) | `0.5` (`FLOAT64`) | `0.5` (`DOUBLE`) |
| **Zero-safe division** | `a / NULLIF(b, 0)` (`1 / 0` yields `inf`/`NaN` in 1.1+) | `a / NULLIF(b, 0)` (`DIV0` returns `0`) | `SAFE_DIVIDE(a, b)` | `NULL` if non-ANSI; `try_divide(a, b)` in ANSI / 4.0+ |
| **`QUALIFY` clause** | Yes | Yes | Yes | No in OSS 3.5 (Databricks SQL / Spark 4.2+) |
| **Day difference (`start` to `end`)** | `DATEDIFF('day', start_d, end_d)` | `DATEDIFF(day, start_d, end_d)` | `DATE_DIFF(end_d, start_d, DAY)` | `DATEDIFF(end_d, start_d)` |
| **Multi-col `COUNT(DISTINCT a, b)`** | No (use CTE) | Yes (skips any NULL) | No (use CTE) | Yes (skips any NULL) |
| **`GROUP BY` aliases / `ALL`** | Aliases: Yes; `ALL`: Yes | Aliases: Yes; `ALL`: Yes | Aliases: Yes; `ALL`: Yes | Aliases: Yes; `ALL`: Yes (3.4+) |

Notes on subtle defaults:
- **Zero-division semantics:** Snowflake `DIV0(a, b)` and `DIV0NULL(a, b)` return `0` instead of `NULL` when `b = 0`, which quietly drags down `AVG()` across cohorts; use `a / NULLIF(b, 0)` when zero denominators should be excluded. DuckDB 1.1+ returns IEEE-754 `inf` or `NaN` for `1 / 0` unless guarded with `NULLIF(b, 0)`. MySQL returns `NULL` for `a / 0` in `SELECT` statements, and Spark SQL returns `NULL` when `spark.sql.ansi.enabled=false` (requiring `try_divide(a, b)` in ANSI mode or Spark 4.0+).
- **DuckDB NULL ordering:** Defaults to `NULLS LAST` for both `ASC` and `DESC` (configurable via `SET default_null_order`).
- **Spark SQL `DATEDIFF`:** Two-argument `DATEDIFF(end, start)` takes the end date first. Three-argument `DATEDIFF(unit, start, end)` (added in Spark 3.4 as an alias for `TIMESTAMPDIFF`) flips to `(unit, start, end)`.
- **MySQL `DATEDIFF` vs `TIMESTAMPDIFF`:** `DATEDIFF(end, start)` puts the end date first, while `TIMESTAMPDIFF(DAY, start, end)` puts the start date first.
- **Oracle `DATE` subtraction:** Oracle `DATE` includes a time component down to seconds, so `end_d - start_d` returns a fractional `NUMBER`; wrap with `TRUNC(end_d) - TRUNC(start_d)` for whole calendar days.

---

## Failure Modes and Portable Fixes

### 1. NULL Ordering in `ORDER BY ... DESC`

In PostgreSQL, Snowflake, and Oracle, `NULL` sorts higher than any non-null value. Ranking top customers with `ORDER BY revenue DESC` pushes rows with `NULL` revenue to rank 1.

```sql
-- Fails in PostgreSQL, Snowflake, and Oracle when revenue can be NULL
SELECT customer_id, revenue
FROM account_metrics
ORDER BY revenue DESC;

-- Portable across Postgres, DuckDB, Snowflake, BigQuery, Spark, Oracle
SELECT customer_id, revenue
FROM account_metrics
ORDER BY revenue DESC NULLS LAST;

-- Portable across MySQL and T-SQL (no NULLS LAST keyword)
SELECT customer_id, revenue
FROM account_metrics
ORDER BY CASE WHEN revenue IS NULL THEN 1 ELSE 0 END ASC, revenue DESC;
```

### 2. Integer Division Truncation

In PostgreSQL and T-SQL, dividing two integer columns truncates toward zero. Because `COUNT(...)` returns an integer (`BIGINT` or `INT`), a conversion rate like `COUNT(paid) / COUNT(*)` silently evaluates to `0` for every cohort below 100% conversion.

```sql
-- Returns 0 in PostgreSQL and T-SQL when paid_users < total_users
SELECT paid_users / total_users AS conversion_rate
FROM cohort_summary;

-- Safe in all 8 dialects: forces non-integer (decimal/float) division and prevents divide-by-zero
SELECT 1.0 * paid_users / NULLIF(total_users, 0) AS conversion_rate
FROM cohort_summary;
```

### 3. `QUALIFY` vs CTE Window Filtering

`QUALIFY` filters window outputs without an outer query, which saves boilerplate in DuckDB, Snowflake, BigQuery, and Databricks SQL (not supported in Apache Spark 3.5 OSS; added in Spark 4.2). Writing `QUALIFY` against PostgreSQL, MySQL, T-SQL, Oracle, or Apache Spark 3.5 raises a syntax error.

```sql
-- Works in DuckDB, Snowflake, BigQuery, Databricks SQL (not OSS Spark 3.5)
SELECT order_id, customer_id, event_ts
FROM order_events
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY order_id
  ORDER BY event_ts DESC
) = 1;

-- Works in all 8 dialects
WITH ranked AS (
  SELECT
    order_id,
    customer_id,
    event_ts,
    ROW_NUMBER() OVER (
      PARTITION BY order_id
      ORDER BY event_ts DESC
    ) AS rn
  FROM order_events
)
SELECT order_id, customer_id, event_ts
FROM ranked
WHERE rn = 1;
```

### 4. `DATE_DIFF` / `DATEDIFF` Argument Order

Swapping `start_date` and `end_date` negates every retention window or SLA calculation. Always verify whether the target engine expects `(end, start)` or `(unit, start, end)`:

- **`(end, start)`:** BigQuery `DATE_DIFF(end_date, start_date, DAY)`, MySQL `DATEDIFF(end_date, start_date)`, Spark 2-arg `DATEDIFF(end_date, start_date)`, PostgreSQL and Oracle `(end_date - start_date)`.
- **`(unit, start, end)`:** Snowflake `DATEDIFF(day, start_date, end_date)`, DuckDB `DATEDIFF('day', start_date, end_date)`, T-SQL `DATEDIFF(day, start_date, end_date)`, Spark 3-arg `DATEDIFF(day, start_date, end_date)`, MySQL `TIMESTAMPDIFF(DAY, start_date, end_date)`.

Snowflake, T-SQL, DuckDB (`date_diff` / `DATEDIFF`), and MySQL 2-arg `DATEDIFF` count calendar unit boundaries crossed rather than full elapsed intervals: `DATEDIFF(day, '2026-01-01 23:59:59', '2026-01-02 00:00:01')` returns `1` day even though only 2 seconds elapsed. Compute elapsed seconds when precision matters.

### 5. `COUNT(DISTINCT ...)` and `NULL` Handling

All eight engines ignore `NULL` in single-column `COUNT(DISTINCT col)`. Two traps still break production queries:

1. **Multi-column distinct:** `COUNT(DISTINCT user_id, session_id)` runs in MySQL, Snowflake, and Spark SQL (and drops any row where either column is `NULL`), but fails with a syntax error in PostgreSQL, DuckDB, BigQuery, T-SQL, and Oracle. Wrapping columns as `COUNT(DISTINCT (a, b))` or `COUNT(DISTINCT STRUCT(a, b))` changes `NULL` semantics because a non-null tuple containing a `NULL` field such as `(1, NULL)` is still counted (and `(NULL, NULL)` is also counted in BigQuery and DuckDB), unlike `COUNT(DISTINCT a, b)` which skips rows where either column is `NULL`.
2. **`LEFT JOIN` zero counts:** `COUNT(*)` counts unmatched NULL-padded join rows as `1`; always count a non-null right-table key like `COUNT(DISTINCT o.order_id)`.

The portable way to count distinct composite keys with explicit NULL policy is a deduplicating CTE:

```sql
WITH distinct_pairs AS (
  SELECT DISTINCT user_id, session_id
  FROM page_views
  WHERE user_id IS NOT NULL
    AND session_id IS NOT NULL
)
SELECT COUNT(*) AS unique_user_sessions
FROM distinct_pairs;
```

### 6. `GROUP BY` Semantics

- **T-SQL** rejects SELECT aliases and column positions (`GROUP BY 1`) in `GROUP BY`. Repeating expressions or computing derived keys in a CTE is mandatory.
- **MySQL** enforces `ONLY_FULL_GROUP_BY` by default since 5.7.5, but older databases with that mode disabled silently return arbitrary values for non-aggregated columns.
- **PostgreSQL** allows omitting columns that are functionally dependent on a grouped primary key, which will fail if ported to Snowflake, BigQuery, or T-SQL. List every non-aggregated output column explicitly when portability matters.
- **`GROUP BY ALL`** is convenient in DuckDB, Snowflake, BigQuery, and Spark 3.4+, but fails on PostgreSQL, MySQL, T-SQL, and Oracle.

---

## Official Engine Documentation

- [PostgreSQL: Sorting Rows (NULLS FIRST / LAST)](https://www.postgresql.org/docs/17/queries-order.html)
- [DuckDB: SQL Overview and QUALIFY](https://duckdb.org/docs/stable/sql/query_syntax/qualify)
- [Snowflake: DATEDIFF and QUALIFY Reference](https://docs.snowflake.com/en/sql-reference/constructs/qualify)
- [BigQuery: Standard SQL Functions and Operators](https://cloud.google.com/bigquery/docs/reference/standard-sql/date_functions)
- [Apache Spark SQL: Built-in Functions and SELECT Syntax](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select.html)
- [MySQL 8.4: Handling of GROUP BY](https://dev.mysql.com/doc/refman/8.4/en/group-by-handling.html)
- [SQL Server (T-SQL): DATEDIFF and Division Operators](https://learn.microsoft.com/en-us/sql/t-sql/functions/datediff-transact-sql)
- [Oracle Database: SQL Language Reference](https://docs.oracle.com/en/database/oracle/oracle-database/23/sqlrf/)
