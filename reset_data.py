#!/usr/bin/env python3
"""Delete all pipeline data so the next run starts from nothing.

The targets are resolved from the *same* configuration the pipeline uses, so
nothing is hard-coded here and a later path change is picked up automatically:

    warehouse            AIS_DB_PATH              (+ its .wal)
    serving database     AIS_SERVING_DB           (+ .wal / .tmp)
    serving Parquet dir  AIS_SERVING_PARQUET_DIR
    log directory        AIS_LOG_DIR

Anything a mode did not produce simply is not on disk, so it is safe to run
after switching ``AIS_SERVING_MODE`` - stale artifacts from the previous mode
are cleaned up too.

This never touches your code or ``.env``. If you want to keep the raw Bronze
archive and only re-derive Silver/Gold, use ``transform.py --full-refresh``
instead.

The warehouse is checked for an open connection first and refused rather than
deleted: on Windows a delete would otherwise succeed even while the daemon is
writing, silently pulling the database out from under it.

Run it from the project folder: relative paths in ``.env`` resolve against the
current directory.

    python reset_data.py             # show the plan, then ask for confirmation
    python reset_data.py --dry-run   # show the plan, delete nothing
    python reset_data.py --yes       # no prompt (unattended)

Exit codes: 0 success, 1 something could not be deleted, 3 the warehouse is
still open (stop the daemon first).
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
from typing import List, Tuple

import duckdb

import ingest

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_LOCKED = 3


def _human(num_bytes: int) -> str:
    """Format a byte count for humans."""
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def _size_of(path: str) -> int:
    """Total bytes of a file, or of every file under a directory."""
    if os.path.isfile(path):
        return os.path.getsize(path)
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def _plan(cfg: ingest.Config) -> List[Tuple[str, str]]:
    """Every artifact the pipeline can produce, as ``(label, path)``."""
    db = os.path.abspath(cfg.db_path)
    serving = os.path.abspath(cfg.serving_db)
    return [
        ("warehouse", db),
        ("warehouse write-ahead log", db + ".wal"),
        ("serving database", serving),
        ("serving write-ahead log", serving + ".wal"),
        ("serving swap file", serving + ".tmp"),
        ("serving Parquet directory", os.path.abspath(cfg.serving_parquet_dir)),
        ("log directory", os.path.abspath(cfg.log_dir)),
    ]


# DuckDB reports a held file as "being used by another process" or, for a
# read-write attempt, as a conflicting "lock"; older builds say "already open".
_IN_USE_HINTS = ("another process", "lock", "already open")


def _warehouse_is_open(path: str) -> bool:
    """True when another process holds the warehouse open.

    DuckDB grants one read-write process OR many readers, so while the daemon is
    connected a read-only probe fails - that is the signal the integration tests
    rely on.

    This check matters more than it looks on Windows. DuckDB opens its file with
    FILE_SHARE_DELETE, so ``os.remove`` *succeeds* even while the daemon is
    writing to it: the file disappears from the directory while the daemon keeps
    its handle and carries on writing into an orphaned file. Nothing about a
    plain delete would warn you. Probing first is what prevents that.
    """
    if not os.path.exists(path):
        return False
    try:
        duckdb.connect(path, read_only=True).close()
        return False
    except Exception as exc:  # noqa: BLE001 - the message is the only signal
        message = str(exc).lower()
        # Any *other* failure (corrupt or not a DuckDB file) means no writer
        # holds it either - a live writer is exactly what yields the in-use
        # error - so those are safe to delete.
        return any(hint in message for hint in _IN_USE_HINTS)


def _delete(path: str) -> None:
    if os.path.isdir(path):
        shutil.rmtree(path)
    elif os.path.exists(path):
        os.remove(path)


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Delete all AIS pipeline data (warehouse, serving copies, logs).",
        epilog="To keep Bronze and rebuild only Silver/Gold: "
               "python transform.py --full-refresh",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="show what would be deleted, delete nothing"
    )
    parser.add_argument(
        "--yes", "-y", action="store_true", help="skip the confirmation prompt"
    )
    args = parser.parse_args(argv)

    try:
        cfg = ingest.load_config(require_api_key=False)
    except SystemExit as exc:  # pragma: no cover - config error
        print(f"Configuration error: {exc}", file=sys.stderr)
        return EXIT_FAILED

    present = [(label, path) for label, path in _plan(cfg) if os.path.exists(path)]

    print("Pipeline data found:")
    if not present:
        print("  (nothing - already clean)")
    for label, path in present:
        mark = "dir " if os.path.isdir(path) else "file"
        print(f"  {mark} {_human(_size_of(path)):>10}  {label:<28} {path}")

    if not present:
        print("\nNothing to delete.")
        return EXIT_OK

    db_path = os.path.abspath(cfg.db_path)
    if _warehouse_is_open(db_path):
        print(
            f"\nERROR: the warehouse is still open:\n  {db_path}\n"
            "Stop the ingestion daemon (Ctrl+C) and try again. DuckDB holds an\n"
            "exclusive lock, so nothing was deleted.",
            file=sys.stderr,
        )
        return EXIT_LOCKED

    if args.dry_run:
        print("\nDry run - nothing was deleted.")
        return EXIT_OK

    if not args.yes:
        try:
            answer = input(f"\nDelete these {len(present)} item(s)? [y/N] ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            answer = "n"
        if answer not in ("y", "yes"):
            print("Aborted - nothing was deleted.")
            return EXIT_OK

    failures: List[Tuple[str, str]] = []
    print()
    for label, path in present:
        try:
            _delete(path)
            print(f"  deleted  {label}")
        except OSError as exc:
            failures.append((label, str(exc)))
            print(f"  FAILED   {label}: {exc}", file=sys.stderr)

    if failures:
        print(
            f"\n{len(failures)} item(s) could not be deleted. A file that is in "
            "use is the usual cause - close any dashboard, notebook or second "
            "daemon holding it open, then run this again.",
            file=sys.stderr,
        )
        return EXIT_FAILED

    print("\nAll pipeline data deleted. The next run starts from scratch.")
    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
