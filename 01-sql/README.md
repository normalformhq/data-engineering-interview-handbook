# 01. Analytical SQL

Production analytical SQL fails on messy data edges: duplicate event rows, `NULL` tie-breakers, zero denominators, silent integer truncation, and dialect defaults that differ between OLTP engines and cloud warehouses. This chapter covers the query patterns and dialect behaviors evaluated in senior and staff SQL rounds.

## What Interviewers Actually Test

| Pattern | Signal Tested | Common Failure Mode |
| --- | --- | --- |
| Gaps and islands | Consecutive streaks, sessionization, state transitions | Forgetting to deduplicate dates before applying `ROW_NUMBER()` |
| Deduplication and ranking | Choosing `ROW_NUMBER()`, `RANK()`, or `DENSE_RANK()` with deterministic tie-breakers | Omitting `NULLS LAST` under `DESC` (Postgres and Snowflake put NULLs first) |
| Funnel and ratio math | Step-order enforcement, zero-denominator safety, numeric precision | Integer division (`1 / 3 = 0`), division by zero, counting retries as extra users |
| Conditional aggregation | Pivoting metrics in a single table scan via `FILTER` or `CASE` | Using `COUNT(*)` instead of `COUNT(col)` after a `LEFT JOIN` |
| Rolling windows | Frame bounds (`ROWS` vs `RANGE`), missing calendar days | Using `ROWS BETWEEN 6 PRECEDING` when dates have gaps instead of a date spine |
| Self-joins and anti-joins | `NOT EXISTS` vs `NOT IN` when right-side keys contain `NULL` | `WHERE id NOT IN (SELECT ...)` returning zero rows because one subquery row is `NULL` |

## Dialect Traps

If your day job uses Snowflake, BigQuery, or DuckDB and the interview runs on PostgreSQL (or vice versa), small dialect defaults will break an otherwise correct query.

Read the full 8-engine comparison in [dialect-traps.md](dialect-traps.md), covering PostgreSQL, DuckDB, Snowflake, BigQuery, Spark SQL, MySQL, T-SQL, and Oracle.

## Executable PostgreSQL Examples

Every script below creates a minimal realistic schema, compares a broken query against a production-safe solution, and verifies both with inline `DO $$` assertions. Run all of them from the repository root with `make test`.

1. [examples/01_gaps_and_islands.sql](examples/01_gaps_and_islands.sql): User activity streaks across month boundaries, showing why duplicate event dates break naive `date - ROW_NUMBER()` island keys unless deduplicated first.
2. [examples/02_dedup_ties_and_nulls.sql](examples/02_dedup_ties_and_nulls.sql): Event stream deduplication with duplicate timestamps, NULL priority tie-breakers (`NULLS LAST`), and exact `ROW_NUMBER()` vs `RANK()` vs `DENSE_RANK()` behavior.
3. [examples/03_integer_division_and_funnel.sql](examples/03_integer_division_and_funnel.sql): Multi-step conversion funnel enforcing step timestamps (`viewed <= started <= paid`), guarding zero denominators with `NULLIF`, and avoiding silent integer truncation.
- Browser sandbox (no install): [NormalForm SQL Playground](https://www.normalform.io/playground/sql)

## Pre-Submission Checklist

Before calling a query finished in a live interview, walk through five checks out loud:

1. **Grain:** What does one row in my final `SELECT` represent, and could any `JOIN` multiply it?
2. **NULLs:** How do `NULL` values behave in my `WHERE`, `JOIN`, `NOT IN`, `ORDER BY`, and `COUNT` clauses?
3. **Ties:** If two rows share the same timestamp or metric, is my tie-breaker deterministic?
4. **Zeros and empties:** What happens when a cohort has zero matching rows or a denominator equals zero?
5. **Dialect assumptions:** Does the target engine support `QUALIFY`, `NULLS LAST`, `ILIKE`, or float division by default?
