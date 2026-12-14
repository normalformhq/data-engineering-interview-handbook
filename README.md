# Data Engineering Interview Handbook

[![Verification Tests](https://github.com/normalformhq/data-engineering-interview-handbook/actions/workflows/test.yml/badge.svg)](https://github.com/normalformhq/data-engineering-interview-handbook/actions/workflows/test.yml)
[![License: MIT / CC BY-SA 4.0](https://img.shields.io/badge/license-MIT%20%2F%20CC%20BY--SA%204.0-blue.svg)](LICENSE)

An open-source technical reference and executable test suite for senior and staff data engineering interviews. Every SQL and data modeling example runs against PostgreSQL 17 with inline assertions, and every Python and Spark skew proof runs on the Python 3.9+ standard library (CI tested on Python 3.12).

> No local PostgreSQL installed? You can run SQL across 8 dialects or sketch ERDs in your browser with the free [SQL Playground](https://www.normalform.io/playground/sql) and [Data Modeling Playground](https://www.normalform.io/playground/data-modeling) maintained by [NormalForm](https://www.normalform.io).

## Interview Loop Structure

| Chapter | Round Focus | Key Artifacts |
| --- | --- | --- |
| [01-sql](01-sql/README.md) | Analytical SQL, windows, dialect traps | 8-dialect matrices, 3 self-asserting PostgreSQL scripts |
| [02-data-modeling](02-data-modeling/README.md) | Dimensional modeling, grain, SCD Type 2, fan-out | Mermaid ERDs, 2 self-asserting PostgreSQL scripts |
| [03-python](03-python/README.md) | Streaming parsing, intervals, quarantine, idempotency | Stdlib pattern matrix, 3 self-asserting Python scripts |
| [04-spark](04-spark/README.md) | Spark 3.5.5 execution plans, skew, joins, spill | `EXPLAIN FORMATTED` guide, skew salting invariant proof |
| [05-system-design](05-system-design/README.md) | CDC, watermarks, lakehouse layout, backfill safety | 45-min checklist, capacity math, [ad attribution case study](05-system-design/case-study-ad-attribution.md) |

## How to Use This Handbook

- **1-week targeted refresh:** Run `make test`, read the pre-submission checklists in Chapters `01` through `03`, scan the Spark `EXPLAIN FORMATTED` signatures in `04-spark/execution-plan-debugging.md`, and rehearse the 45-minute capacity math and failure modes in `05-system-design/`.
- **4-week full pass:** Spend Week 1 rewriting the SQL and SCD Type 2 examples from scratch against Postgres; Week 2 implementing the streaming chunker, sessionizer, and JSONL quarantine pipeline without looking at the solutions; Week 3 drilling Spark plan diagnosis and skew salting; Week 4 whiteboarding end-to-end CDC, watermark, and multi-tenant rollup designs under a 45-minute timer.

## Running the Executable Suite

### Prerequisites

- Python 3.9+ (required for `make test-python` and the test runners; CI runs on Python 3.12)
- PostgreSQL 17 binaries (`psql`, `initdb`, `pg_ctl`), e.g. `brew install postgresql@17` on macOS, or `psql` on `PATH` pointing at any reachable PostgreSQL instance via `DATABASE_URL`

### Commands

```bash
make test         # Run all 5 PostgreSQL 17 scripts + 4 Python scripts
make test-sql     # Run PostgreSQL 17 SQL assertions only
make test-python  # Run Python stdlib assertions only
```

When `DATABASE_URL` is unset, `scripts/verify_sql.py` initializes an isolated local PostgreSQL cluster over a Unix socket in a temporary directory, runs every `.sql` file with `ON_ERROR_STOP=1`, and removes the cluster on exit. To run against Docker instead (still requires `psql` on `PATH`):

```bash
docker run --rm -d --name pg17 -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:17
DATABASE_URL="postgresql://postgres:postgres@localhost:5432/postgres" make test-sql
```

## Repository Layout

```text
.
├── 01-sql/
│   ├── README.md
│   ├── dialect-traps.md
│   └── examples/
│       ├── 01_gaps_and_islands.sql
│       ├── 02_dedup_ties_and_nulls.sql
│       └── 03_integer_division_and_funnel.sql
├── 02-data-modeling/
│   ├── README.md
│   ├── scd-type-2.md
│   ├── star-schema-fanout.md
│   └── examples/
│       ├── 01_scd2_point_in_time_overlap.sql
│       └── 02_fact_fanout_double_counting.sql
├── 03-python/
│   ├── README.md
│   └── examples/
│       ├── 01_streaming_chunk_dedup.py
│       ├── 02_interval_merge_and_sessionization.py
│       └── 03_idempotent_jsonl_pipeline.py
├── 04-spark/
│   ├── README.md
│   ├── execution-plan-debugging.md
│   └── examples/
│       └── 01_skew_salting_invariant.py
├── 05-system-design/
│   ├── README.md
│   ├── pipeline-tradeoffs.md
│   └── case-study-ad-attribution.md
├── scripts/
│   ├── verify_sql.py
│   └── verify_python.py
├── CONTRIBUTING.md
├── Makefile
└── LICENSE
```

## Canonical References

- Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017)
- Ralph Kimball and Margy Ross, *The Data Warehouse Toolkit*, 3rd Edition (Wiley, 2013)
- [PostgreSQL 17 Documentation](https://www.postgresql.org/docs/17/)
- [Apache Spark 3.5.5 SQL Performance Tuning](https://spark.apache.org/docs/3.5.5/sql-performance-tuning.html)
- [Apache Iceberg Documentation](https://iceberg.apache.org/docs/latest/)
- [Delta Lake Documentation](https://docs.delta.io/latest/index.html)

## License & Maintainers

Code and SQL scripts are licensed under the [MIT License](LICENSE). Prose documentation is licensed under [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/).

Maintained by the engineers behind [NormalForm](https://www.normalform.io).
