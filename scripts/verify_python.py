#!/usr/bin/env python3
"""Discover and run all self-asserting Python examples across the handbook.

Behavior:
- Auto-discovers **/examples/*.py files under the repository root.
- Verifies each example contains at least one `assert` statement.
- Executes each script in an isolated Python subprocess and reports per-script
  PASS/FAIL status and wall-clock timing.
"""

from __future__ import annotations

from pathlib import Path
import subprocess
import sys
import time


REPO_ROOT = Path(__file__).resolve().parent.parent


def discover_python_files() -> list[Path]:
    files = sorted(
        path
        for path in REPO_ROOT.glob("*/examples/*.py")
        if path.is_file() and not path.name.startswith("_")
    )
    if not files:
        raise RuntimeError("No Python example files found under */examples/*.py.")
    return files


def check_has_assertions(py_path: Path) -> None:
    text = py_path.read_text(encoding="utf-8")
    if "assert " not in text:
        raise RuntimeError(
            f"{py_path.relative_to(REPO_ROOT)} does not contain any assert statement."
        )


def run_python_file(py_path: Path) -> tuple[bool, float, str]:
    start = time.monotonic()
    result = subprocess.run(
        [sys.executable, str(py_path)],
        cwd=str(REPO_ROOT),
        text=True,
        capture_output=True,
    )
    elapsed = time.monotonic() - start
    if result.returncode != 0:
        detail = (result.stderr or result.stdout).strip()
        return False, elapsed, detail
    return True, elapsed, ""


def main() -> int:
    py_files = discover_python_files()
    version = sys.version.split()[0]
    print(f"Target: Python {version} ({sys.executable})")

    failures = 0
    for py_path in py_files:
        rel = py_path.relative_to(REPO_ROOT)
        check_has_assertions(py_path)
        ok, elapsed, err = run_python_file(py_path)
        if ok:
            print(f"  PASS  {rel} ({elapsed * 1000:.0f} ms)")
        else:
            failures += 1
            print(f"  FAIL  {rel} ({elapsed * 1000:.0f} ms)", file=sys.stderr)
            print(f"        {err}", file=sys.stderr)

    passed = len(py_files) - failures
    print(f"\nSummary: {passed}/{len(py_files)} Python examples passed.")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
