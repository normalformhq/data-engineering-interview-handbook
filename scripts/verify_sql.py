#!/usr/bin/env python3
"""Run and verify all executable SQL examples against PostgreSQL.

Behavior:
- Auto-discovers *.sql files under 01-sql/examples/ and 02-data-modeling/examples/.
- If DATABASE_URL is set, executes each file in a fresh temporary schema against
  that server using psql -v ON_ERROR_STOP=1 and drops the schema afterward.
- If DATABASE_URL is unset, initializes a clean ephemeral PostgreSQL cluster in a
  temporary directory over a Unix socket (checking Homebrew paths automatically),
  runs every file, and shuts down and removes the cluster on exit.
"""

from __future__ import annotations

import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
import time


REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_DIRS = (
    REPO_ROOT / "01-sql" / "examples",
    REPO_ROOT / "02-data-modeling" / "examples",
)
EXTRA_PG_BIN_DIRS = (
    "/opt/homebrew/opt/postgresql@17/bin",
    "/opt/homebrew/bin",
    "/usr/local/opt/postgresql@17/bin",
    "/usr/local/bin",
    "/usr/lib/postgresql/17/bin",
)


def build_pg_env() -> dict[str, str]:
    env = os.environ.copy()
    existing = env.get("PATH", "").split(os.pathsep) if env.get("PATH") else []
    prepend = [d for d in EXTRA_PG_BIN_DIRS if Path(d).is_dir() and d not in existing]
    if prepend:
        env["PATH"] = os.pathsep.join(prepend + existing)
    return env


def require_binary(name: str, env: dict[str, str], *, using_database_url: bool = False) -> str:
    path = shutil.which(name, path=env.get("PATH"))
    if not path:
        if using_database_url:
            raise RuntimeError(
                f"Required PostgreSQL client '{name}' was not found on PATH. "
                "Install the PostgreSQL client (e.g. `brew install postgresql@17` or `apt-get install postgresql-client`) to run against DATABASE_URL."
            )
        raise RuntimeError(
            f"Required PostgreSQL binary '{name}' was not found on PATH. "
            "Install PostgreSQL 17 (e.g. `brew install postgresql@17`) or set DATABASE_URL."
        )
    return path


def discover_sql_files() -> list[Path]:
    files: list[Path] = []
    for directory in EXAMPLE_DIRS:
        if not directory.is_dir():
            continue
        files.extend(sorted(directory.glob("*.sql")))
    if not files:
        raise RuntimeError("No .sql example files found to verify.")
    return files


def check_has_assertions(sql_path: Path) -> None:
    text = sql_path.read_text(encoding="utf-8")
    if "RAISE EXCEPTION" not in text.upper():
        raise RuntimeError(
            f"{sql_path.relative_to(REPO_ROOT)} does not contain any RAISE EXCEPTION assertion."
        )


def run_psql(
    psql_bin: str,
    conn_args: list[str],
    extra_args: list[str],
    env: dict[str, str],
) -> subprocess.CompletedProcess[str]:
    cmd = [psql_bin, *conn_args, "-X", "-q", "-v", "ON_ERROR_STOP=1", *extra_args]
    return subprocess.run(cmd, env=env, text=True, capture_output=True)


def run_sql_file_in_schema(
    psql_bin: str,
    conn_args: list[str],
    sql_path: Path,
    schema_name: str,
    env: dict[str, str],
) -> tuple[bool, float, str]:
    start = time.monotonic()
    setup = run_psql(
        psql_bin,
        conn_args,
        ["-c", f"DROP SCHEMA IF EXISTS {schema_name} CASCADE; CREATE SCHEMA {schema_name};"],
        env,
    )
    if setup.returncode != 0:
        elapsed = time.monotonic() - start
        return False, elapsed, setup.stderr.strip() or setup.stdout.strip()

    try:
        result = run_psql(
            psql_bin,
            conn_args,
            ["-c", f"SET search_path TO {schema_name};", "-f", str(sql_path)],
            env,
        )
        elapsed = time.monotonic() - start
        if result.returncode != 0:
            detail = (result.stderr or result.stdout).strip()
            return False, elapsed, detail
        return True, elapsed, ""
    finally:
        run_psql(
            psql_bin,
            conn_args,
            ["-c", f"DROP SCHEMA IF EXISTS {schema_name} CASCADE;"],
            env,
        )


def run_with_connection(
    psql_bin: str,
    conn_args: list[str],
    sql_files: list[Path],
    env: dict[str, str],
) -> int:
    ver = run_psql(psql_bin, conn_args, ["-tA", "-c", "SELECT version();"], env)
    if ver.returncode != 0:
        print(f"ERROR: Could not connect to PostgreSQL:\n{ver.stderr}", file=sys.stderr)
        return 1
    print(f"Target: {ver.stdout.strip()}")

    pid = os.getpid()
    failures = 0
    for idx, sql_path in enumerate(sql_files, start=1):
        rel = sql_path.relative_to(REPO_ROOT)
        check_has_assertions(sql_path)
        schema = f"handbook_verify_{pid}_{idx}"
        ok, elapsed, err = run_sql_file_in_schema(psql_bin, conn_args, sql_path, schema, env)
        if ok:
            print(f"  PASS  {rel} ({elapsed * 1000:.0f} ms)")
        else:
            failures += 1
            print(f"  FAIL  {rel} ({elapsed * 1000:.0f} ms)", file=sys.stderr)
            print(f"        {err}", file=sys.stderr)

    passed = len(sql_files) - failures
    print(f"\nSummary: {passed}/{len(sql_files)} SQL examples passed.")
    return 0 if failures == 0 else 1


def run_ephemeral_local_postgres(sql_files: list[Path], env: dict[str, str]) -> int:
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        print(
            "ERROR: Ephemeral local PostgreSQL (initdb/pg_ctl) cannot run as root. "
            "Run as a non-root user or set DATABASE_URL to a reachable PostgreSQL instance.",
            file=sys.stderr,
        )
        return 1

    initdb_bin = require_binary("initdb", env)
    pg_ctl_bin = require_binary("pg_ctl", env)
    psql_bin = require_binary("psql", env)

    tmpdir = Path(tempfile.mkdtemp(prefix="de-handbook-pg-"))
    pgdata = tmpdir / "data"
    sockdir = tmpdir / "sock"
    logfile = tmpdir / "postgres.log"
    sockdir.mkdir()

    started = False
    try:
        init = subprocess.run(
            [
                initdb_bin,
                "-D",
                str(pgdata),
                "-U",
                "postgres",
                "--auth=trust",
                "--no-sync",
                "-E",
                "UTF8",
            ],
            env=env,
            text=True,
            capture_output=True,
        )
        if init.returncode != 0:
            print(f"ERROR: initdb failed:\n{init.stderr}", file=sys.stderr)
            return 1

        start = subprocess.run(
            [
                pg_ctl_bin,
                "-D",
                str(pgdata),
                "-l",
                str(logfile),
                "-w",
                "-o",
                f"-k {shlex.quote(str(sockdir))} -h ''",
                "start",
            ],
            env=env,
            text=True,
            capture_output=True,
        )
        if start.returncode != 0:
            log_tail = logfile.read_text(encoding="utf-8") if logfile.exists() else ""
            print(f"ERROR: pg_ctl start failed:\n{start.stderr}\n{log_tail}", file=sys.stderr)
            return 1
        started = True

        conn_args = ["-h", str(sockdir), "-U", "postgres", "-d", "postgres"]
        return run_with_connection(psql_bin, conn_args, sql_files, env)
    finally:
        if started:
            subprocess.run(
                [pg_ctl_bin, "-D", str(pgdata), "-m", "immediate", "-w", "stop"],
                env=env,
                text=True,
                capture_output=True,
            )
        shutil.rmtree(tmpdir, ignore_errors=True)


def main() -> int:
    try:
        env = build_pg_env()
        sql_files = discover_sql_files()
        database_url = env.get("DATABASE_URL", "").strip()

        if database_url:
            psql_bin = require_binary("psql", env, using_database_url=True)
            return run_with_connection(psql_bin, [database_url], sql_files, env)

        return run_ephemeral_local_postgres(sql_files, env)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
