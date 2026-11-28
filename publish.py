#!/usr/bin/env python3
"""Publish the Gold Star Schema to a read-only serving artifact.

DuckDB permits only ONE read-write process per database file, so a dashboard
cannot read ``maritime_prod.duckdb`` while ``ingest.py`` holds it open - not
even with ``read_only=True``. This module bridges that gap: it copies the Gold
tables out of the warehouse into a separate artifact that has **no writer**, so
any number of readers can open it concurrently.

Three modes:

``duckdb``
    Writes a standalone ``maritime_serving.duckdb``. The file is built under a
    ``.tmp`` name and swapped in with :func:`os.replace`, so readers always see
    a complete database and never a half-written one.

``parquet``
    Writes one ``<table>.parquet`` per Gold table into a directory. Parquet
    needs no database handle at all, which suits Jupyter/Pandas workflows.

``both``
    Produces both artifacts from the same refresh. Useful when one consumer
    wants a single attachable file while another wants plain files; the DuckDB
    swap happens first, so it is the one to check for readiness.

No mode requires the readers to coordinate with the daemon.
"""

from __future__ import annotations

import logging
import os
import time
from contextlib import suppress
from typing import Iterable, Optional, Sequence

import duckdb

from settings import DEFAULT_SERVING_DB, DEFAULT_SERVING_PARQUET_DIR

LOG = logging.getLogger("ais.publish")

# The documented Serving Layer is the Gold Star Schema: five dimensions and
# five fact tables. The Silver tables stay behind - they are internal staging,
# so publishing them would only widen the artifact without helping a dashboard.
SERVING_TABLES: Sequence[str] = (
    "dim_vessel",
    "dim_port",
    "dim_maritime_area",
    "dim_date",
    "dim_aid_to_navigation",
    "fact_position_reports",
    "fact_voyage_updates",
    "fact_vessel_activity",
    "fact_port_calls",
    "fact_daily_vessel_activity",
)

MODE_DUCKDB = "duckdb"
MODE_PARQUET = "parquet"
MODE_BOTH = "both"
MODE_NONE = "none"
VALID_MODES = (MODE_DUCKDB, MODE_PARQUET, MODE_BOTH, MODE_NONE)


def _literal(path: str) -> str:
    """Render a filesystem path as a safe SQL string literal."""
    return "'" + path.replace("\\", "/").replace("'", "''") + "'"


def _remove_quietly(path: str) -> None:
    for candidate in (path, path + ".wal"):
        with suppress(OSError):
            os.remove(candidate)


def _swap(tmp: str, final: str, retries: int, retry_delay: float, log: logging.Logger) -> None:
    """Atomically move ``tmp`` onto ``final``, retrying transient Windows locks."""
    last_exc: Optional[BaseException] = None
    for attempt in range(1, retries + 1):
        try:
            os.replace(tmp, final)
            return
        except OSError as exc:  # reader may momentarily hold the target
            last_exc = exc
            log.warning(
                "Serving file swap failed (attempt %d/%d): %s", attempt, retries, exc
            )
            time.sleep(retry_delay)

    _remove_quietly(tmp)
    raise RuntimeError(f"Could not publish serving artifact to {final}: {last_exc}")


def publish_duckdb(
    con: duckdb.DuckDBPyConnection,
    target_path: str,
    tables: Iterable[str] = SERVING_TABLES,
    *,
    retries: int = 5,
    retry_delay: float = 1.0,
    log: logging.Logger = LOG,
) -> str:
    """Materialise ``tables`` into a standalone DuckDB file at ``target_path``."""
    target = os.path.abspath(target_path)
    parent = os.path.dirname(target)
    if parent:
        os.makedirs(parent, exist_ok=True)

    tmp = target + ".tmp"
    _remove_quietly(tmp)

    attached = False
    try:
        con.execute(f"ATTACH {_literal(tmp)} AS serving")
        attached = True
        for table in tables:
            con.execute(
                f"CREATE OR REPLACE TABLE serving.{table} AS SELECT * FROM {table}"
            )
        con.execute("DETACH serving")
        attached = False
    except BaseException:
        if attached:
            with suppress(Exception):
                con.execute("DETACH serving")
        _remove_quietly(tmp)
        raise

    # A lingering write-ahead log would be orphaned by the swap and corrupt the
    # served data, so refuse to publish if one survived the detach.
    if os.path.exists(tmp + ".wal"):
        _remove_quietly(tmp)
        raise RuntimeError(
            f"Serving database {tmp} still has a write-ahead log after detach; "
            "refusing to publish an incomplete artifact."
        )

    _swap(tmp, target, retries, retry_delay, log)
    log.info("Published serving database -> %s", target)
    return target


def publish_parquet(
    con: duckdb.DuckDBPyConnection,
    target_dir: str,
    tables: Iterable[str] = SERVING_TABLES,
    *,
    retries: int = 5,
    retry_delay: float = 1.0,
    log: logging.Logger = LOG,
) -> str:
    """Export each Gold table to ``<target_dir>/<table>.parquet``."""
    target = os.path.abspath(target_dir)
    os.makedirs(target, exist_ok=True)

    for table in tables:
        final = os.path.join(target, f"{table}.parquet")
        tmp = final + ".tmp"
        _remove_quietly(tmp)
        con.execute(
            f"COPY (SELECT * FROM {table}) TO {_literal(tmp)} (FORMAT PARQUET)"
        )
        _swap(tmp, final, retries, retry_delay, log)

    log.info("Published serving Parquet -> %s", target)
    return target


def publish(
    con: duckdb.DuckDBPyConnection,
    mode: str,
    *,
    duckdb_path: str = DEFAULT_SERVING_DB,
    parquet_dir: str = DEFAULT_SERVING_PARQUET_DIR,
    tables: Iterable[str] = SERVING_TABLES,
    log: logging.Logger = LOG,
) -> Optional[str]:
    """Publish the serving artifact(s) in the requested ``mode``.

    ``duckdb``, ``parquet``, ``both`` or ``none``. Returns the primary artifact
    path (the database file in ``both`` mode) or ``None`` when disabled.
    """
    if mode == MODE_NONE:
        log.debug("Serving publish disabled")
        return None
    if mode == MODE_DUCKDB:
        return publish_duckdb(con, duckdb_path, tables, log=log)
    if mode == MODE_PARQUET:
        return publish_parquet(con, parquet_dir, tables, log=log)
    if mode == MODE_BOTH:
        # Database first: it is the atomic single-file swap, so a reader that
        # only waits on that artifact still sees a complete star schema while
        # the per-table Parquet files are still being written.
        target = publish_duckdb(con, duckdb_path, tables, log=log)
        publish_parquet(con, parquet_dir, tables, log=log)
        return target
    raise ValueError(f"Unknown serving mode {mode!r}; expected one of {VALID_MODES}")
