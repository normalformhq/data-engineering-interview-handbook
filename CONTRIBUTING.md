# Contributing

Contributions that add concrete interview failure modes, dialect edge cases, or executable proofs are welcome.

## Adding an Executable Example

1. **SQL (`01-sql/examples/` or `02-data-modeling/examples/`):** Add a numbered `.sql` file that seeds a minimal schema, demonstrates the buggy query alongside the fixed query, and verifies both with `DO $$ ... RAISE EXCEPTION ... END $$;` assertions.
2. **Python or Spark proof (`03-python/examples/` or `04-spark/examples/`):** Add a numbered `.py` file using only the Python 3.9+ standard library with `assert` statements proving both the failure mode and the fix.
3. **Verify locally:** Run `make test` from the repository root (both `scripts/verify_sql.py` and `scripts/verify_python.py` auto-discover new files).

## Style Rules

- Target PostgreSQL 17 for SQL scripts, Apache Spark 3.5.5 for Spark plans, and Python 3.9+ stdlib for Python scripts.
- Keep prose direct and concrete: state the failure mode, show the fix, and cite official engine documentation for dialect claims.
