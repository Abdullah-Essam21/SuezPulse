#!/usr/bin/env python3
"""Opt-in retention and maintenance for the AIS warehouse.

The pipeline keeps every Bronze row by default.  Over a long 24/7 run
``raw_ais_stream`` eventually dominates the database file, so this command
offers an explicit, watermark-safe way to prune it and to report where the
space is going.

Actions (all opt-in - with no action flag the command only reports):

    --prune-bronze        delete raw_ais_stream rows older than --days
    --days N              retention window for --prune-bronze (default 30)
    --checkpoint          flush the write-ahead log into the database file
    --dry-run             show the plan, change nothing
    --yes                 skip the prune confirmation prompt

Pruning is safe by construction:

* It never deletes a row at or after the transform watermark
  (``transform_state.last_received_at``), so unprocessed Bronze is preserved.
  If the watermark is older than the requested cutoff, the cutoff is clamped
  to the watermark and a warning is printed.
* If Bronze has rows but no watermark exists, the command refuses to prune:
  nothing has been transformed, so every row is still unprocessed.
* A prune is followed by ``CHECKPOINT`` so the delete is flushed out of the
  write-ahead log.

DuckDB grants one read-write process per database file, so the ingestion daemon
must be stopped first.  Even the read-only report cannot open the warehouse
while the daemon holds it.  The serving copy has no Bronze table and is not a
substitute.

Run::

    python maintenance.py                       # report only
    python maintenance.py --prune-bronze        # 30-day retention
    python maintenance.py --prune-bronze --days 14
    python maintenance.py --checkpoint
    python maintenance.py --prune-bronze --dry-run
    python maintenance.py --prune-bronze --yes

Exit codes: 0 success, 1 a maintenance action failed or was refused, 2 usage /
database-not-found, 3 the warehouse is still open (stop the daemon first).
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import duckdb

import settings
import transform

try:  # Optional dependency; the CLI works without a .env file.
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    def load_dotenv(*_args: Any, **_kwargs: Any) -> bool:
        return False

LOG = logging.getLogger("ais.maintenance")

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2
EXIT_LOCKED = 3

DEFAULT_RETENTION_DAYS = 30.0
BRONZE_TABLE = "raw_ais_stream"
DEAD_LETTER_TABLE = "dead_letter_queue"
WATERMARK_PIPELINE = transform.PIPELINE_NAME


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #


def _human(num_bytes: int) -> str:
    """Format a byte count for humans."""
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def _file_size(path: str) -> int:
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def _table_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    row = con.execute(
        "SELECT count(*) FROM duckdb_tables() WHERE table_name = ?", [name]
    ).fetchone()
    return bool(row and row[0])


def _table_stats(
    con: duckdb.DuckDBPyConnection, name: str
) -> Optional[Dict[str, Any]]:
    """Return row count and timestamp range for a Bronze-style table."""
    if not _table_exists(con, name):
        return None
    rows, oldest, newest = con.execute(
        f"SELECT count(*), min(received_at), max(received_at) FROM {name}"
    ).fetchone()
    return {"rows": int(rows), "oldest": oldest, "newest": newest}


def _watermark(con: duckdb.DuckDBPyConnection) -> Optional[datetime]:
    if not _table_exists(con, "transform_state"):
        return None
    row = con.execute(
        "SELECT last_received_at FROM transform_state WHERE pipeline = ?",
        [WATERMARK_PIPELINE],
    ).fetchone()
    return row[0] if row else None


def _database_blocks(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    """Return block accounting from ``PRAGMA database_size``.

    The formatted size strings are deliberately ignored; block counts are
    exact integers and let the caller compute used/reusable bytes.
    """
    try:
        row = con.execute("PRAGMA database_size").fetchone()
    except duckdb.Error:  # pragma: no cover - very old DuckDB
        return {
            "block_size": 0,
            "total_blocks": 0,
            "used_blocks": 0,
            "free_blocks": 0,
        }
    # database_name, database_size, block_size, total_blocks, used_blocks,
    # free_blocks, wal_size, memory_usage, memory_limit
    return {
        "block_size": int(row[2]),
        "total_blocks": int(row[3]),
        "used_blocks": int(row[4]),
        "free_blocks": int(row[5]),
    }


def _largest_tables(
    con: duckdb.DuckDBPyConnection, limit: int = 10
) -> List[Dict[str, Any]]:
    rows = con.execute(
        """
        SELECT table_name, estimated_size
        FROM duckdb_tables()
        WHERE NOT internal
          AND schema_name = 'main'
          AND NOT temporary
        ORDER BY estimated_size DESC, table_name
        LIMIT ?
        """,
        [limit],
    ).fetchall()
    return [{"name": name, "estimated_bytes": int(size)} for name, size in rows]


# --------------------------------------------------------------------------- #
# Reporting
# --------------------------------------------------------------------------- #


def build_report(
    con: duckdb.DuckDBPyConnection, db_path: str
) -> Dict[str, Any]:
    """Collect file, block, Bronze and table-size information."""
    db_path = os.path.abspath(db_path)
    return {
        "db_path": db_path,
        "db_bytes": _file_size(db_path),
        "wal_bytes": _file_size(db_path + ".wal"),
        "blocks": _database_blocks(con),
        "bronze": _table_stats(con, BRONZE_TABLE),
        "dead_letter": _table_stats(con, DEAD_LETTER_TABLE),
        "watermark": _watermark(con),
        "tables": _largest_tables(con),
    }


def _print_table(label: str, stats: Optional[Dict[str, Any]]) -> None:
    if stats is None:
        print(f"  {label:<20} (missing)")
        return
    oldest = stats["oldest"] if stats["oldest"] is not None else "-"
    newest = stats["newest"] if stats["newest"] is not None else "-"
    print(
        f"  {label:<20} {stats['rows']:>12,} rows  "
        f"{oldest} .. {newest}"
    )


def print_report(report: Dict[str, Any]) -> None:
    print(f"Warehouse: {report['db_path']}")
    print(f"  {'database file':<20} {_human(report['db_bytes']):>12}")
    print(f"  {'write-ahead log':<20} {_human(report['wal_bytes']):>12}")

    blocks = report["blocks"]
    if blocks["total_blocks"]:
        block_size = blocks["block_size"]
        used = blocks["used_blocks"] * block_size
        free = blocks["free_blocks"] * block_size
        print(
            f"  {'blocks':<20} {blocks['total_blocks']:>12,} total  "
            f"{blocks['used_blocks']:,} used  {blocks['free_blocks']:,} free"
        )
        print(
            f"  {'reusable space':<20} {_human(free):>12} "
            f"({_human(used)} in use)"
        )

    print("\nBronze:")
    _print_table(BRONZE_TABLE, report["bronze"])
    _print_table(DEAD_LETTER_TABLE, report["dead_letter"])
    watermark = report["watermark"]
    print(
        f"  {'transform watermark':<20} "
        f"{watermark if watermark is not None else '(none)'}"
    )

    if report["tables"]:
        print("\nLargest tables (estimated):")
        for table in report["tables"]:
            print(
                f"  {table['name']:<28} "
                f"{_human(table['estimated_bytes']):>12}"
            )


# --------------------------------------------------------------------------- #
# Retention
# --------------------------------------------------------------------------- #


def plan_prune(
    con: duckdb.DuckDBPyConnection,
    days: float,
    *,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Work out what a Bronze prune would delete, without changing anything.

    ``received_at`` is a naive UTC timestamp, so ``now`` is normalised the same
    way.  The effective cutoff is clamped to the transform watermark whenever
    the watermark is older than the requested cutoff, which protects rows that
    have not been transformed yet.
    """
    if not math.isfinite(days) or days <= 0:
        raise ValueError("days must be a finite number > 0")
    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is not None:
        now = now.astimezone(timezone.utc).replace(tzinfo=None)
    requested_cutoff = now - timedelta(days=days)

    base: Dict[str, Any] = {
        "requested_cutoff": requested_cutoff,
        "effective_cutoff": None,
        "watermark": None,
        "bronze_rows": 0,
        "rows": 0,
        "clamped": False,
        "status": "ready",
        "reason": "",
    }

    if not _table_exists(con, BRONZE_TABLE):
        base.update(status="no_table", reason="raw_ais_stream does not exist")
        return base

    bronze_rows = int(
        con.execute(f"SELECT count(*) FROM {BRONZE_TABLE}").fetchone()[0]
    )
    base["bronze_rows"] = bronze_rows
    if bronze_rows == 0:
        base["effective_cutoff"] = requested_cutoff
        return base

    watermark = _watermark(con)
    base["watermark"] = watermark
    if watermark is None:
        base.update(
            status="no_watermark",
            reason=(
                "raw_ais_stream has rows but transform_state has no watermark; "
                "run transform.py first so the rows are processed"
            ),
        )
        return base

    effective_cutoff = requested_cutoff
    if watermark < requested_cutoff:
        effective_cutoff = watermark
        base["clamped"] = True

    rows = int(
        con.execute(
            f"SELECT count(*) FROM {BRONZE_TABLE} WHERE received_at < ?",
            [effective_cutoff],
        ).fetchone()[0]
    )
    base.update(effective_cutoff=effective_cutoff, rows=rows)
    return base


def apply_prune(con: duckdb.DuckDBPyConnection, plan: Dict[str, Any]) -> int:
    """Delete the rows described by a ready plan and return the row count."""
    if plan["status"] != "ready" or plan["rows"] == 0:
        return 0
    con.execute(
        f"DELETE FROM {BRONZE_TABLE} WHERE received_at < ?",
        [plan["effective_cutoff"]],
    )
    return int(plan["rows"])


def checkpoint(con: duckdb.DuckDBPyConnection) -> None:
    """Flush the write-ahead log into the database file."""
    con.execute("CHECKPOINT")


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def _print_plan(plan: Dict[str, Any], days: float) -> None:
    print("\nRetention plan:")
    print(
        f"  requested cutoff   {plan['requested_cutoff']}  "
        f"({days:g} days)"
    )
    print(f"  effective cutoff   {plan['effective_cutoff']}")
    print(
        f"  rows to delete     {plan['rows']:,} "
        f"of {plan['bronze_rows']:,} Bronze rows"
    )
    if plan["clamped"]:
        print(
            f"  WARNING: the transform watermark ({plan['watermark']}) is older "
            "than the requested cutoff.\n"
            "           Only rows older than the watermark will be deleted. "
            "Run transform.py\n"
            "           to process the backlog before pruning further."
        )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Report warehouse size and optionally prune Bronze retention "
            "(opt-in; the default keeps everything)."
        ),
        epilog=(
            "The ingestion daemon must be stopped: DuckDB grants one read-write "
            "process per database file."
        ),
    )
    parser.add_argument(
        "--db",
        default=None,
        help=(
            "Path to the DuckDB warehouse "
            "(default: AIS_DB_PATH or data/maritime_prod.duckdb)."
        ),
    )
    parser.add_argument(
        "--prune-bronze",
        action="store_true",
        help="delete raw_ais_stream rows older than --days (asks first)",
    )
    parser.add_argument(
        "--days",
        type=float,
        default=None,
        metavar="N",
        help=(
            "retention window for --prune-bronze "
            f"(default: {DEFAULT_RETENTION_DAYS:g} days)"
        ),
    )
    parser.add_argument(
        "--checkpoint",
        action="store_true",
        help="flush the write-ahead log into the database file",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="show the plan, change nothing",
    )
    parser.add_argument(
        "--yes",
        "-y",
        action="store_true",
        help="skip the prune confirmation prompt",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        help="logging level (default: %(default)s)",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.days is not None and not args.prune_bronze:
        parser.error("--days requires --prune-bronze")
    if args.days is not None and (
        not math.isfinite(args.days) or args.days <= 0
    ):
        parser.error("--days must be a finite number > 0")
    days = args.days if args.days is not None else DEFAULT_RETENTION_DAYS

    settings.setup_logging(args.log_level.upper())
    load_dotenv()

    db_path = os.path.abspath(
        args.db or os.environ.get("AIS_DB_PATH") or settings.DEFAULT_DB_PATH
    )
    if not os.path.exists(db_path):
        print(f"Database not found: {db_path}", file=sys.stderr)
        return EXIT_USAGE

    mutating = (args.prune_bronze or args.checkpoint) and not args.dry_run
    try:
        con = duckdb.connect(db_path, read_only=not mutating)
    except duckdb.IOException as exc:
        print(
            f"Cannot open {db_path}:\n  {exc}\n"
            "Stop the ingestion daemon first: DuckDB grants one read-write "
            "process per database file.",
            file=sys.stderr,
        )
        return EXIT_LOCKED
    except Exception as exc:  # noqa: BLE001 - report any open failure
        print(f"Cannot open {db_path}: {exc}", file=sys.stderr)
        return EXIT_FAILED

    try:
        report = build_report(con, db_path)
        print_report(report)

        if not args.prune_bronze and not args.checkpoint:
            return EXIT_OK

        did_prune = False
        if args.prune_bronze:
            plan = plan_prune(con, days)
            if plan["status"] == "no_table":
                print("\nBronze table does not exist; nothing to prune.")
            elif plan["status"] == "no_watermark":
                print(
                    "\nRefusing to prune: raw_ais_stream has rows but no "
                    "transform watermark.\nRun transform.py first so the rows "
                    "are processed.",
                    file=sys.stderr,
                )
                return EXIT_FAILED
            else:
                _print_plan(plan, days)
                if plan["rows"] == 0:
                    print("Nothing to prune.")
                elif args.dry_run:
                    print("\nDry run - nothing was deleted.")
                else:
                    if not args.yes:
                        try:
                            answer = input(
                                f"\nDelete {plan['rows']:,} Bronze rows? [y/N] "
                            ).strip().lower()
                        except (EOFError, KeyboardInterrupt):
                            answer = "n"
                        if answer not in ("y", "yes"):
                            print("Aborted - nothing was deleted.")
                            return EXIT_OK
                    deleted = apply_prune(con, plan)
                    did_prune = True
                    print(f"\nDeleted {deleted:,} rows from {BRONZE_TABLE}.")

        if args.checkpoint or did_prune:
            if args.dry_run:
                print("Dry run - checkpoint skipped.")
            else:
                try:
                    checkpoint(con)
                except duckdb.Error as exc:
                    print(f"Checkpoint failed: {exc}", file=sys.stderr)
                    return EXIT_FAILED
                after = build_report(con, db_path)
                print(
                    "Checkpoint complete: write-ahead log "
                    f"{_human(after['wal_bytes'])}."
                )

        return EXIT_OK
    except duckdb.Error as exc:
        print(f"Maintenance failed: {exc}", file=sys.stderr)
        return EXIT_FAILED
    finally:
        con.close()


if __name__ == "__main__":
    raise SystemExit(main())
