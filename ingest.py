#!/usr/bin/env python3
"""Real-Time Maritime AIS Ingestion Daemon (Bronze Layer).

Connects to the aisstream.io WebSocket API, subscribes to one or more
geographic bounding boxes, and bulk-appends every received AIS envelope to a
DuckDB bronze table (``raw_ais_stream``).

Design highlights (see ``ais_pipeline_specification.md``):

* WSS connection with ``permessage-deflate`` compression enabled.
* Infinite reconnect loop with jittered exponential backoff (2s -> 60s).
* Subscription payload transmitted immediately after the socket opens so the
  < 3 second contract is never at risk.
* Micro-batching: flush at ``AIS_BATCH_SIZE`` records OR after
  ``AIS_BATCH_WINDOW_SECONDS``, whichever comes first.
* Short-lived ``BEGIN``/``COMMIT`` batch transactions against a single
  read-write DuckDB connection.
* Malformed payloads are quarantined in ``dead_letter_queue`` without
  interrupting the ingestion loop.
* A task watchdog turns an unexpectedly dead background task into a graceful
  shutdown, so the process cannot linger half-alive.
* A startup catch-up refresh publishes anything a previous process wrote but
  did not finish publishing before an abrupt stop.
* Every Gold refresh cycle is timed and logged; a cycle longer than the refresh
  interval raises a warning (cycles never overlap).

Run::

    python ingest.py                 # start the daemon
    python ingest.py --init-db       # create/upgrade the Bronze schema and exit

Configuration is read from environment variables (a ``.env`` file is loaded
automatically if present).  See ``.env.example`` for the full list.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import random
import signal
import sys
import time
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Dict, List, NamedTuple, Optional, Sequence, Tuple

import duckdb
import websockets
from websockets.exceptions import WebSocketException

import publish
import transform
from settings import (
    DEFAULT_DB_PATH,
    DEFAULT_LOG_DIR,
    DEFAULT_SERVING_DB,
    DEFAULT_SERVING_PARQUET_DIR,
    setup_logging,
)

try:  # Optional dependency; the daemon works fine without a .env file.
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    def load_dotenv(*_args: Any, **_kwargs: Any) -> bool:
        return False


LOG = logging.getLogger("ais.ingest")

# --------------------------------------------------------------------------- #
# Constants / defaults
# --------------------------------------------------------------------------- #

DEFAULT_STREAM_URL = "wss://stream.aisstream.io/v0/stream"
# aisstream can take well over 10 seconds to complete the WebSocket upgrade
# when the stream service is busy, so allow a generous handshake window.
DEFAULT_STREAM_OPEN_TIMEOUT = 60.0
DEFAULT_BATCH_SIZE = 250
DEFAULT_BATCH_WINDOW = 5.0
DEFAULT_QUEUE_MAXSIZE = 20_000
DEFAULT_MAX_RETRIES = 3

# Default subscription area: the Strait of Malacca / Singapore Strait.
DEFAULT_BOUNDING_BOXES: List[List[List[float]]] = [[[1.15, 103.50], [1.45, 104.15]]]

# Subscription filter, grouped by the tier each type belongs to.
#
# Tier 1 - high-volume operational telemetry
#   PositionReport                -> fact_position_reports (Class A)
#   StandardClassBPositionReport  -> fact_position_reports (Class B)
#   ExtendedClassBPositionReport  -> fact_position_reports + dim_vessel (Carries
#                                    name / type / dimensions in the same frame)
# Tier 2 - low-volume contextual data
#   ShipStaticData                -> dim_vessel + voyage history
#                                    (destination, ETA, draught)
#   StaticDataReport              -> dim_vessel (Class B static: name, call sign,
#                                    type, dimensions)
#   AidsToNavigationReport        -> dim_aid_to_navigation (buoys, beacons,
#                                    virtual marks)
DEFAULT_MESSAGE_TYPES: Tuple[str, ...] = (
    "PositionReport",
    "StandardClassBPositionReport",
    "ExtendedClassBPositionReport",
    "ShipStaticData",
    "StaticDataReport",
    "AidsToNavigationReport",
)

BACKOFF_BASE_SECONDS = 2.0
BACKOFF_MAX_SECONDS = 60.0

STATS_INTERVAL_SECONDS = 60.0

# How often the daemon refreshes the Silver/Gold layers and the serving copy.
DEFAULT_TRANSFORM_INTERVAL = 60.0


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class Config:
    """Resolved runtime configuration."""

    api_key: Optional[str]
    stream_url: str
    stream_open_timeout: float
    db_path: str
    bounding_boxes: List[List[List[float]]]
    message_types: Tuple[str, ...]
    mmsi_filters: Tuple[str, ...]
    batch_size: int
    batch_window: float
    queue_maxsize: int
    max_retries: int
    log_level: str
    log_dir: str
    transform_enabled: bool
    transform_interval: float
    serving_mode: str
    serving_db: str
    serving_parquet_dir: str

    def subscription_payload(self) -> Dict[str, Any]:
        """Build the aisstream.io subscription object (sent on every connect)."""
        payload: Dict[str, Any] = {
            "APIKey": self.api_key,
            "BoundingBoxes": self.bounding_boxes,
        }
        if self.message_types:
            payload["FilterMessageTypes"] = list(self.message_types)
        if self.mmsi_filters:
            payload["FiltersShipMMSI"] = list(self.mmsi_filters)
        return payload


def _env_str(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value.strip() if value and value.strip() else default


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw)
    except ValueError:
        raise SystemExit(f"{name} must be an integer, got {raw!r}")


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw)
    except ValueError:
        raise SystemExit(f"{name} must be a number, got {raw!r}")


def _env_csv(name: str, default: Sequence[str]) -> Tuple[str, ...]:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return tuple(default)
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _parse_bounding_boxes(raw: Optional[str]) -> List[List[List[float]]]:
    """Parse/validate ``AIS_BOUNDING_BOXES`` as ``[[[lat, lon], [lat, lon]], ...]``."""
    if raw is None or not raw.strip():
        return [list(box) for box in DEFAULT_BOUNDING_BOXES]

    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"AIS_BOUNDING_BOXES is not valid JSON: {exc}")

    if not isinstance(data, list) or not data:
        raise SystemExit(
            "AIS_BOUNDING_BOXES must be a non-empty JSON array of "
            "[[lat, lon], [lat, lon]] boxes"
        )

    boxes: List[List[List[float]]] = []
    for box in data:
        if (
            not isinstance(box, list)
            or len(box) != 2
            or any(not isinstance(corner, list) or len(corner) != 2 for corner in box)
        ):
            raise SystemExit(
                f"Invalid bounding box {box!r}; expected [[lat, lon], [lat, lon]]"
            )
        try:
            (lat1, lon1), (lat2, lon2) = (
                (float(box[0][0]), float(box[0][1])),
                (float(box[1][0]), float(box[1][1])),
            )
        except (TypeError, ValueError):
            raise SystemExit(f"Bounding box coordinates must be numbers: {box!r}")

        if not (
            -90.0 <= lat1 <= 90.0
            and -90.0 <= lat2 <= 90.0
            and -180.0 <= lon1 <= 180.0
            and -180.0 <= lon2 <= 180.0
        ):
            raise SystemExit(f"Bounding box out of range: {box!r}")

        boxes.append([[lat1, lon1], [lat2, lon2]])

    return boxes


def load_config(require_api_key: bool = True) -> Config:
    """Load configuration from the environment (and ``.env`` if available)."""
    load_dotenv()

    api_key = os.environ.get("AISSTREAM_API_KEY")
    api_key = api_key.strip() if api_key else None
    if require_api_key and not api_key:
        raise SystemExit(
            "AISSTREAM_API_KEY is not set. Create a .env file (see .env.example) "
            "or export the variable before starting the daemon."
        )

    batch_size = _env_int("AIS_BATCH_SIZE", DEFAULT_BATCH_SIZE)
    if batch_size < 1:
        raise SystemExit("AIS_BATCH_SIZE must be >= 1")

    batch_window = _env_float("AIS_BATCH_WINDOW_SECONDS", DEFAULT_BATCH_WINDOW)
    if batch_window <= 0:
        raise SystemExit("AIS_BATCH_WINDOW_SECONDS must be > 0")

    queue_maxsize = _env_int("AIS_QUEUE_MAXSIZE", DEFAULT_QUEUE_MAXSIZE)
    if queue_maxsize < 1:
        raise SystemExit("AIS_QUEUE_MAXSIZE must be >= 1")

    max_retries = _env_int("AIS_DB_MAX_RETRIES", DEFAULT_MAX_RETRIES)
    if max_retries < 1:
        raise SystemExit("AIS_DB_MAX_RETRIES must be >= 1")

    serving_mode = _env_str("AIS_SERVING_MODE", publish.MODE_DUCKDB).lower()
    if serving_mode not in publish.VALID_MODES:
        raise SystemExit(
            f"AIS_SERVING_MODE must be one of {', '.join(publish.VALID_MODES)}, "
            f"got {serving_mode!r}"
        )

    transform_interval = _env_float(
        "AIS_TRANSFORM_INTERVAL_SECONDS", DEFAULT_TRANSFORM_INTERVAL
    )
    if transform_interval <= 0:
        raise SystemExit("AIS_TRANSFORM_INTERVAL_SECONDS must be > 0")

    stream_open_timeout = _env_float(
        "AIS_STREAM_OPEN_TIMEOUT_SECONDS", DEFAULT_STREAM_OPEN_TIMEOUT
    )
    if stream_open_timeout <= 0:
        raise SystemExit("AIS_STREAM_OPEN_TIMEOUT_SECONDS must be > 0")

    return Config(
        api_key=api_key,
        stream_url=_env_str("AIS_STREAM_URL", DEFAULT_STREAM_URL),
        stream_open_timeout=stream_open_timeout,
        db_path=_env_str("AIS_DB_PATH", DEFAULT_DB_PATH),
        bounding_boxes=_parse_bounding_boxes(os.environ.get("AIS_BOUNDING_BOXES")),
        message_types=_env_csv("AIS_MESSAGE_TYPES", DEFAULT_MESSAGE_TYPES),
        mmsi_filters=_env_csv("AIS_MMSI_FILTERS", ()),
        batch_size=batch_size,
        batch_window=batch_window,
        queue_maxsize=queue_maxsize,
        max_retries=max_retries,
        log_level=_env_str("AIS_LOG_LEVEL", "INFO").upper(),
        log_dir=_env_str("AIS_LOG_DIR", DEFAULT_LOG_DIR),
        transform_enabled=_env_bool("AIS_TRANSFORM_ENABLED", True),
        transform_interval=transform_interval,
        serving_mode=serving_mode,
        serving_db=_env_str("AIS_SERVING_DB", DEFAULT_SERVING_DB),
        serving_parquet_dir=_env_str(
            "AIS_SERVING_PARQUET_DIR", DEFAULT_SERVING_PARQUET_DIR
        ),
    )


# --------------------------------------------------------------------------- #
# Storage (DuckDB Bronze layer)
# --------------------------------------------------------------------------- #


class DuckDBWriter:
    """Owns the single read-write DuckDB connection used by the daemon.

    All methods are synchronous (DuckDB is a blocking library) and are invoked
    from a worker thread via :func:`asyncio.to_thread` so the event loop keeps
    draining the socket.
    """

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._conn: Optional[duckdb.DuckDBPyConnection] = None

    # -- lifecycle --------------------------------------------------------- #

    def open(self) -> None:
        path = os.path.abspath(self._db_path)
        self._conn = duckdb.connect(path)
        self._create_schema()
        LOG.info("DuckDB ready at %s", path)

    def close(self) -> None:
        if self._conn is not None:
            with suppress(Exception):
                self._conn.close()
            self._conn = None

    def _create_schema(self) -> None:
        assert self._conn is not None
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS raw_ais_stream (
                received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                message_type VARCHAR,
                raw_json JSON
            )
            """
        )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS dead_letter_queue (
                received_at TIMESTAMP,
                error VARCHAR,
                raw_payload VARCHAR
            )
            """
        )
        LOG.debug("Bronze schema verified")

    # -- writes ------------------------------------------------------------ #

    def insert_batch(
        self,
        rows: Sequence[Tuple[datetime, Optional[str], str]],
        dlq_rows: Sequence[Tuple[datetime, str, str]],
    ) -> None:
        """Append one batch inside a short-lived transaction."""
        if not rows and not dlq_rows:
            return

        conn = self._conn
        if conn is None:
            raise RuntimeError("DuckDB connection is not open")

        conn.execute("BEGIN TRANSACTION")
        try:
            if rows:
                conn.executemany(
                    "INSERT INTO raw_ais_stream "
                    "(received_at, message_type, raw_json) VALUES (?, ?, ?)",
                    rows,
                )
            if dlq_rows:
                conn.executemany(
                    "INSERT INTO dead_letter_queue "
                    "(received_at, error, raw_payload) VALUES (?, ?, ?)",
                    dlq_rows,
                )
            conn.execute("COMMIT")
        except BaseException:
            with suppress(Exception):
                conn.execute("ROLLBACK")
            raise


# --------------------------------------------------------------------------- #
# Records & batched writer
# --------------------------------------------------------------------------- #


class Record(NamedTuple):
    """A single decoded stream frame ready for the bronze layer."""

    received_at: datetime
    message_type: Optional[str]
    raw_payload: str
    error: Optional[str] = None

    @property
    def is_valid(self) -> bool:
        return self.error is None


class BatchWriter:
    """Consumer that micro-batches records and flushes them to DuckDB."""

    def __init__(self, cfg: Config, writer: DuckDBWriter, stop_event: asyncio.Event) -> None:
        self._cfg = cfg
        self._writer = writer
        self._stop = stop_event
        self.queue: "asyncio.Queue[Optional[Record]]" = asyncio.Queue(
            maxsize=cfg.queue_maxsize
        )

        # Counters (also used by the stats reporter).
        self.enqueued = 0
        self.persisted = 0
        self.quarantined = 0
        self.lost = 0

    async def submit(self, record: Record) -> None:
        await self.queue.put(record)
        self.enqueued += 1

    @property
    def queue_depth(self) -> int:
        return self.queue.qsize()

    def _next_timeout(self, batch: List[Record], window_start: Optional[float]) -> float:
        if batch and window_start is not None:
            elapsed = time.monotonic() - window_start
            return max(0.0, self._cfg.batch_window - elapsed)
        return self._cfg.batch_window

    async def run(self) -> None:
        """Drain the queue until the shutdown sentinel arrives."""
        batch: List[Record] = []
        window_start: Optional[float] = None

        while True:
            timeout = self._next_timeout(batch, window_start)
            try:
                record = await asyncio.wait_for(self.queue.get(), timeout)
            except asyncio.TimeoutError:
                if batch:
                    await self._flush(batch)
                    batch, window_start = [], None
                continue

            if record is None:  # shutdown sentinel
                if batch:
                    await self._flush(batch)
                break

            if window_start is None:
                window_start = time.monotonic()
            batch.append(record)

            if len(batch) >= self._cfg.batch_size:
                await self._flush(batch)
                batch, window_start = [], None

    async def _flush(self, batch: List[Record]) -> None:
        rows = [
            (r.received_at, r.message_type, r.raw_payload)
            for r in batch
            if r.is_valid
        ]
        dlq_rows = [
            (r.received_at, r.error or "unknown", r.raw_payload)
            for r in batch
            if not r.is_valid
        ]

        last_exc: Optional[BaseException] = None
        for attempt in range(1, self._cfg.max_retries + 1):
            try:
                await asyncio.to_thread(self._writer.insert_batch, rows, dlq_rows)
            except Exception as exc:  # noqa: BLE001 - retried below
                last_exc = exc
                LOG.warning(
                    "DuckDB flush failed (attempt %d/%d): %s",
                    attempt,
                    self._cfg.max_retries,
                    exc,
                )
                if attempt < self._cfg.max_retries:
                    await asyncio.sleep(min(2.0 * attempt, 10.0))
                continue

            self.persisted += len(rows)
            self.quarantined += len(dlq_rows)
            LOG.debug(
                "Flushed %d record(s) (%d quarantined)", len(rows), len(dlq_rows)
            )
            return

        self.lost += len(batch)
        LOG.error(
            "Dropping %d record(s) after %d failed flush attempts: %s",
            len(batch),
            self._cfg.max_retries,
            last_exc,
        )


# --------------------------------------------------------------------------- #
# AIS stream client
# --------------------------------------------------------------------------- #


class AISStreamClient:
    """Resilient WebSocket reader that feeds the :class:`BatchWriter`."""

    def __init__(self, cfg: Config, sink: BatchWriter, stop_event: asyncio.Event) -> None:
        self._cfg = cfg
        self._sink = sink
        self._stop = stop_event
        self._healthy = False  # set once the subscription is confirmed

    # -- backoff helpers --------------------------------------------------- #

    @staticmethod
    def _backoff_delay(attempt: int) -> float:
        ceiling = min(BACKOFF_MAX_SECONDS, BACKOFF_BASE_SECONDS * (2 ** attempt))
        # Equal jitter: never hammer the endpoint, never sleep the full ceiling.
        return random.uniform(ceiling / 2.0, ceiling)

    async def _sleep(self, delay: float) -> None:
        """Sleep for ``delay`` seconds, waking early if shutdown is requested."""
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=delay)

    # -- main loop --------------------------------------------------------- #

    async def run(self) -> None:
        attempt = 0
        while not self._stop.is_set():
            self._healthy = False
            try:
                await self._stream_once()
            except asyncio.CancelledError:
                raise
            except WebSocketException as exc:
                LOG.warning("WebSocket closed: %s: %s", type(exc).__name__, exc)
            except OSError as exc:
                LOG.warning("Network error: %s: %s", type(exc).__name__, exc)
            except Exception as exc:  # noqa: BLE001 - never kill the daemon
                LOG.exception("Unexpected stream error: %s", exc)

            if self._stop.is_set():
                break

            if self._healthy:
                attempt = 0  # the session was good; next retry can be quick
            delay = self._backoff_delay(attempt)
            attempt += 1
            LOG.info("Reconnecting in %.1fs (attempt %d)", delay, attempt)
            await self._sleep(delay)

    async def _stream_once(self) -> None:
        LOG.info("Connecting to %s", self._cfg.stream_url)
        async with websockets.connect(
            self._cfg.stream_url,
            compression="deflate",   # permessage-deflate
            max_queue=self._cfg.queue_maxsize,  # bounded: a stall -> TCP backpressure
            max_size=2 ** 23,
            open_timeout=self._cfg.stream_open_timeout,
            ping_interval=20,
            ping_timeout=20,
            close_timeout=10,
        ) as ws:
            # ---- < 3 second subscription contract ------------------------
            await ws.send(json.dumps(self._cfg.subscription_payload()))
            LOG.info(
                "Subscription sent: %d bounding box(es), message types=%s",
                len(self._cfg.bounding_boxes),
                ",".join(self._cfg.message_types) or "all",
            )

            async for frame in ws:
                if self._stop.is_set():
                    break
                await self._handle_frame(frame)

        LOG.info("Stream closed by peer")

    # -- frame handling ---------------------------------------------------- #

    async def _handle_frame(self, frame: Any) -> None:
        received_at = datetime.now(timezone.utc).replace(tzinfo=None)
        text = (
            frame.decode("utf-8", "replace")
            if isinstance(frame, (bytes, bytearray))
            else str(frame)
        )

        try:
            envelope = json.loads(text)
            if not isinstance(envelope, dict):
                raise ValueError("payload is not a JSON object")
        except (ValueError, TypeError) as exc:
            LOG.warning("Malformed JSON quarantined: %s", exc)
            await self._sink.submit(
                Record(received_at, None, text, f"{type(exc).__name__}: {exc}")
            )
            return

        raw_type = envelope.get("MessageType")
        message_type = str(raw_type) if raw_type is not None else "UNKNOWN"

        if message_type == "SubscriptionConfirmation":
            self._healthy = True
            self._log_confirmation(envelope)
            # Control-plane frame: useful in the log, noise in Bronze. Silver
            # never reads it, so do not store one row per reconnect.
            return

        await self._sink.submit(Record(received_at, message_type, text))

    @staticmethod
    def _log_confirmation(envelope: Dict[str, Any]) -> None:
        message = envelope.get("Message")
        compression = message.get("CompressionEnabled") if isinstance(message, dict) else None
        if compression:
            LOG.info("Subscription confirmed (permessage-deflate negotiated)")
        else:
            LOG.warning(
                "Subscription confirmed, but CompressionEnabled=%r; the stream "
                "is uncompressed and may be bandwidth-limited.",
                compression,
            )


# --------------------------------------------------------------------------- #
# Gold layer refresh + serving publish
# --------------------------------------------------------------------------- #


class GoldPublisher:
    """Periodically refreshes Silver/Gold and republishes the serving artifact.

    This runs on its own DuckDB connection to the *same* file. DuckDB permits
    several connections inside one process, and the exclusive file lock only
    guards against other processes - so this coexists with the ingest writer
    while still stopping any external dashboard from opening the warehouse.

    Because the serving artifact has no writer, dashboards can open it
    read-only at any time.

    The first cycle runs immediately as a **startup catch-up**. If a previous
    process wrote Bronze rows but was killed before its final refresh, the
    serving artifact is repaired on restart instead of staying stale until the
    next interval.

    Each cycle is timed. A cycle longer than ``AIS_TRANSFORM_INTERVAL_SECONDS``
    is logged as a warning; cycles still never overlap because they run
    sequentially on this one task, and ``_cycle_lock`` also serialises the
    shutdown refresh.
    """

    def __init__(self, cfg: Config, stop_event: asyncio.Event) -> None:
        self._cfg = cfg
        self._stop = stop_event
        self.runs = 0
        self.publishes = 0
        self.last_error: Optional[str] = None
        self.last_cycle_seconds = 0.0
        self.max_cycle_seconds = 0.0
        self.cycle_overruns = 0
        self._cycle_lock = asyncio.Lock()

    async def run(self) -> None:
        """Catch up once, then refresh on a fixed cadence until ``stop`` is set.

        The startup catch-up runs before the first interval wait, so a restart
        after an abrupt stop publishes the pending data immediately.

        Shutdown deliberately does NOT trigger a refresh from here. The final
        refresh has to observe the *drained* Bronze table, so the shutdown
        sequence invokes it explicitly once the writer has flushed. Refreshing
        from this loop instead races that flush: the task is woken by the very
        stop signal that begins the drain, so it could run - and publish - while
        the last batch was still sitting in memory.
        """
        LOG.info("Startup catch-up refresh")
        await self._cycle()

        while True:
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self._cfg.transform_interval
                )
            if self._stop.is_set():
                return
            await self._cycle()

    async def refresh_once(self) -> None:
        """Run exactly one refresh + publish cycle (used at shutdown)."""
        await self._cycle()

    async def _cycle(self) -> None:
        async with self._cycle_lock:
            started = time.monotonic()
            try:
                await asyncio.to_thread(self._cycle_sync)
            except Exception as exc:  # noqa: BLE001 - never kill the ingestion loop
                self.last_error = f"{type(exc).__name__}: {exc}"
                LOG.exception("Silver/Gold refresh failed; will retry next interval")
            finally:
                elapsed = time.monotonic() - started
                self.last_cycle_seconds = elapsed
                self.max_cycle_seconds = max(self.max_cycle_seconds, elapsed)
                if elapsed > self._cfg.transform_interval:
                    self.cycle_overruns += 1
                    LOG.warning(
                        "Gold refresh cycle took %.1fs, exceeding the %.0fs "
                        "interval; cycles still do not overlap, but consider "
                        "raising AIS_TRANSFORM_INTERVAL_SECONDS",
                        elapsed,
                        self._cfg.transform_interval,
                    )
                else:
                    LOG.info("Gold refresh cycle finished in %.1fs", elapsed)

    def _cycle_sync(self) -> None:
        connection = duckdb.connect(os.path.abspath(self._cfg.db_path))
        try:
            result = transform.run_transform(connection)
            if result["status"] != "ok":
                return

            self.runs += 1
            deltas = result["deltas"]
            changed = any(deltas.values())

            if not changed and self._serving_exists():
                return

            for name, delta in deltas.items():
                if delta:
                    LOG.info(
                        "Gold refresh: %-24s %+d (total %d)",
                        name,
                        delta,
                        result["after"][name],
                    )

            publish.publish(
                connection,
                self._cfg.serving_mode,
                duckdb_path=self._cfg.serving_db,
                parquet_dir=self._cfg.serving_parquet_dir,
            )
            self.publishes += 1
        finally:
            connection.close()

    def _serving_exists(self) -> bool:
        """True only when *every* configured artifact is already on disk.

        A no-change cycle skips publishing, so this must return False when any
        piece is missing - otherwise a first run that produced no deltas would
        never create the artifact, and a half-written ``both`` publish would
        never be completed.
        """
        mode = self._cfg.serving_mode
        if mode == publish.MODE_NONE:
            return True

        ready = []
        if mode in (publish.MODE_DUCKDB, publish.MODE_BOTH):
            ready.append(os.path.exists(os.path.abspath(self._cfg.serving_db)))
        if mode in (publish.MODE_PARQUET, publish.MODE_BOTH):
            # Check every file, not just the directory: a failed half of a
            # `both` publish must be retried even when the feed is idle.
            parquet_dir = os.path.abspath(self._cfg.serving_parquet_dir)
            ready.append(
                all(
                    os.path.exists(os.path.join(parquet_dir, f"{table}.parquet"))
                    for table in publish.SERVING_TABLES
                )
            )
        return all(ready)


# --------------------------------------------------------------------------- #
# Observability
# --------------------------------------------------------------------------- #


async def stats_reporter(
    sink: BatchWriter,
    stop_event: asyncio.Event,
    publisher: Optional["GoldPublisher"] = None,
) -> None:
    """Periodically log throughput and queue health."""
    interval = STATS_INTERVAL_SECONDS
    while True:
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=interval)
            return

        LOG.info(
            "stats | persisted=%d quarantined=%d lost=%d submitted=%d queue_depth=%d",
            sink.persisted,
            sink.quarantined,
            sink.lost,
            sink.enqueued,
            sink.queue_depth,
        )
        if publisher is not None:
            LOG.info(
                "gold  | refreshes=%d publishes=%d last_cycle=%.1fs "
                "max_cycle=%.1fs overruns=%d%s",
                publisher.runs,
                publisher.publishes,
                publisher.last_cycle_seconds,
                publisher.max_cycle_seconds,
                publisher.cycle_overruns,
                f" last_error={publisher.last_error}" if publisher.last_error else "",
            )


# --------------------------------------------------------------------------- #
# Bootstrap
# --------------------------------------------------------------------------- #


async def watchdog(
    tasks: Dict[str, "asyncio.Task[Any]"],
    stop_event: asyncio.Event,
    log: logging.Logger = LOG,
) -> None:
    """Request a graceful shutdown when a critical task ends unexpectedly.

    A background task that dies silently would leave the process alive but no
    longer ingesting (or no longer refreshing Gold). Rather than hang in that
    state, the watchdog logs the failure and sets the same stop event as
    SIGINT/SIGTERM, so the normal drain and final publish still run. A service
    supervisor can then restart the process.

    Normal shutdown is not a failure: when ``stop_event`` is set first the
    watchdog returns immediately and lets ``amain`` unwind.
    """
    if not tasks:
        return

    stop_waiter = asyncio.create_task(stop_event.wait(), name="watchdog-stop")
    try:
        while True:
            done, _ = await asyncio.wait(
                [stop_waiter, *tasks.values()],
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_waiter in done or stop_event.is_set():
                return
            for name, task in tasks.items():
                if task not in done:
                    continue
                if task.cancelled():
                    detail = "was cancelled"
                else:
                    exc = task.exception()
                    detail = (
                        f"failed with {type(exc).__name__}: {exc}"
                        if exc is not None
                        else "exited unexpectedly"
                    )
                log.error(
                    "Critical task %r %s; requesting graceful shutdown",
                    name,
                    detail,
                )
                stop_event.set()
                return
    finally:
        if not stop_waiter.done():
            stop_waiter.cancel()
            with suppress(asyncio.CancelledError):
                await stop_waiter


async def _cancel_task(task: Optional["asyncio.Task[Any]"], name: str) -> None:
    """Cancel ``task`` and wait for it, tolerating cancellation or failure.

    Shutdown must continue even when the task already died: the watchdog has
    logged the cause, and re-raising here would skip the writer drain and the
    final publish.
    """
    if task is None:
        return
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    except Exception:  # noqa: BLE001 - already reported by the watchdog
        LOG.debug("%s ended with an error during shutdown", name, exc_info=True)


def _install_signal_handlers(loop: asyncio.AbstractEventLoop, stop_event: asyncio.Event) -> None:
    """Wire SIGINT/SIGTERM to a graceful shutdown event (cross-platform)."""
    for signame in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, signame, None)
        if sig is None:
            continue
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError, ValueError):
            # Windows (Proactor loop) only supports signal.signal().
            def _handler(*_args: Any) -> None:
                loop.call_soon_threadsafe(stop_event.set)

            with suppress(ValueError, OSError, AttributeError):
                signal.signal(sig, _handler)


async def amain(cfg: Config) -> None:
    stop_event = asyncio.Event()
    _install_signal_handlers(asyncio.get_running_loop(), stop_event)

    writer = DuckDBWriter(cfg.db_path)
    writer.open()

    sink = BatchWriter(cfg, writer, stop_event)
    client = AISStreamClient(cfg, sink, stop_event)

    writer_task = asyncio.create_task(sink.run(), name="batch-writer")
    stream_task = asyncio.create_task(client.run(), name="ais-stream")

    publisher = GoldPublisher(cfg, stop_event) if cfg.transform_enabled else None
    publisher_task = (
        asyncio.create_task(publisher.run(), name="gold-publisher")
        if publisher is not None
        else None
    )
    stats_task = asyncio.create_task(
        stats_reporter(sink, stop_event, publisher), name="stats"
    )

    # Watch the tasks whose silent death would leave the daemon running but no
    # longer doing its job. The stats reporter is observability only, so its
    # failure must not stop ingestion.
    critical_tasks: Dict[str, "asyncio.Task[Any]"] = {
        "batch-writer": writer_task,
        "ais-stream": stream_task,
    }
    if publisher_task is not None:
        critical_tasks["gold-publisher"] = publisher_task
    watchdog_task = asyncio.create_task(
        watchdog(critical_tasks, stop_event), name="watchdog"
    )

    LOG.info(
        "AIS ingestion daemon started (batch=%d records / %.1fs window)",
        cfg.batch_size,
        cfg.batch_window,
    )
    if publisher is not None:
        LOG.info(
            "Gold refresh every %.0fs (serving mode: %s)",
            cfg.transform_interval,
            cfg.serving_mode,
        )

    try:
        await stop_event.wait()
    finally:
        LOG.info("Shutdown requested; draining buffers")

        # The watchdog returns on its own once the stop event is set; cancel it
        # here in case it is still between polls.
        await _cancel_task(watchdog_task, "watchdog")
        await _cancel_task(stream_task, "ais-stream")

        # Wake the writer so it can flush and exit without waiting for the
        # batch window to elapse. A writer that already died is tolerated: the
        # watchdog logged the cause and the remaining shutdown steps still run.
        try:
            await asyncio.wait_for(sink.queue.put(None), timeout=30)
            await writer_task
        except asyncio.TimeoutError:
            LOG.error("Batch writer did not drain in time; cancelling it")
            await _cancel_task(writer_task, "batch-writer")
        except Exception:  # noqa: BLE001 - already reported by the watchdog
            LOG.debug("Batch writer ended with an error during shutdown", exc_info=True)

        # Stop the refresh cadence before the final pass. The task is already
        # awake - the stop signal that got us here is the same one it waits on -
        # and awaiting it guarantees any in-flight cycle has finished, so the
        # final refresh cannot open a second writer alongside it.
        if publisher_task is not None:
            try:
                await asyncio.wait_for(publisher_task, timeout=300)
            except asyncio.TimeoutError:
                LOG.error("Gold refresh task did not stop in time; cancelling it")
                await _cancel_task(publisher_task, "gold-publisher")
            except Exception:  # noqa: BLE001 - already reported by the watchdog
                LOG.debug(
                    "Gold publisher ended with an error during shutdown",
                    exc_info=True,
                )

            # Runs one last refresh so Gold and the serving copy include the
            # final flushed batch. It runs AFTER the drain above, which is the
            # whole point: run any earlier and the last batch would be missed.
            if publisher is not None:
                try:
                    await asyncio.wait_for(publisher.refresh_once(), timeout=300)
                except asyncio.TimeoutError:
                    LOG.error("Final Gold refresh timed out")
                except Exception:  # noqa: BLE001 - already logged inside the task
                    pass

        await _cancel_task(stats_task, "stats")

        writer.close()
        LOG.info(
            "Stopped | persisted=%d quarantined=%d lost=%d",
            sink.persisted,
            sink.quarantined,
            sink.lost,
        )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Real-time maritime AIS ingestion daemon (Bronze layer)."
    )
    parser.add_argument(
        "--init-db",
        action="store_true",
        help="Create/upgrade the Bronze schema and exit (no API key required).",
    )
    parser.add_argument(
        "--log-level",
        default=None,
        help="Override AIS_LOG_LEVEL (e.g. DEBUG, INFO, WARNING).",
    )
    args = parser.parse_args(argv)

    cfg = load_config(require_api_key=not args.init_db)
    if args.log_level:
        cfg = replace(cfg, log_level=args.log_level.upper())

    setup_logging(cfg.log_level, cfg.log_dir)

    if args.init_db:
        try:
            writer = DuckDBWriter(cfg.db_path)
            writer.open()
            writer.close()
        except duckdb.IOException as exc:
            LOG.error(
                "Cannot open %s: %s\nThe warehouse is already open - "
                "stop the running daemon first.",
                os.path.abspath(cfg.db_path),
                exc,
            )
            return 3
        LOG.info("Bronze schema initialisation complete")
        return 0

    try:
        asyncio.run(amain(cfg))
    except KeyboardInterrupt:
        LOG.info("Interrupted by user")
    except duckdb.IOException as exc:
        LOG.error(
            "Cannot open %s: %s\nThe warehouse is already open - "
            "stop the running daemon first.",
            os.path.abspath(cfg.db_path),
            exc,
        )
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
