"""Offline tests for daemon robustness (hardening Phase 3).

These tests never open a socket and never touch the live warehouse.  They
exercise the task watchdog, the startup catch-up cycle, cycle timing and the
serialisation that keeps refresh cycles from overlapping.

Run with::

    python -m unittest discover -s tests -p test_ingest.py
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import time
import unittest
from contextlib import suppress
from unittest.mock import patch

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import ingest  # noqa: E402


def _config(**overrides):
    """Build a Config without reading .env or touching any real path."""
    values = dict(
        api_key=None,
        stream_url=ingest.DEFAULT_STREAM_URL,
        stream_open_timeout=ingest.DEFAULT_STREAM_OPEN_TIMEOUT,
        db_path="unused.duckdb",
        bounding_boxes=[[[1.0, 103.0], [1.1, 103.1]]],
        message_types=(),
        mmsi_filters=(),
        batch_size=1,
        batch_window=0.1,
        queue_maxsize=10,
        max_retries=1,
        log_level="INFO",
        log_dir="unused_logs",
        transform_enabled=True,
        transform_interval=60.0,
        serving_mode="none",
        serving_db="unused_serving.duckdb",
        serving_parquet_dir="unused_parquet",
    )
    values.update(overrides)
    return ingest.Config(**values)


class WatchdogTest(unittest.TestCase):
    def test_failing_critical_task_requests_shutdown(self) -> None:
        async def scenario() -> None:
            stop = asyncio.Event()

            async def boom() -> None:
                raise RuntimeError("stream died")

            task = asyncio.create_task(boom(), name="ais-stream")
            with self.assertLogs("ais.ingest", level="ERROR") as captured:
                await asyncio.wait_for(
                    ingest.watchdog({"ais-stream": task}, stop), timeout=5
                )

            self.assertTrue(stop.is_set())
            self.assertTrue(
                any("ais-stream" in line and "stream died" in line
                    for line in captured.output),
                captured.output,
            )

        asyncio.run(scenario())

    def test_clean_exit_of_critical_task_requests_shutdown(self) -> None:
        async def scenario() -> None:
            stop = asyncio.Event()

            async def finish() -> None:
                return None

            task = asyncio.create_task(finish(), name="batch-writer")
            with self.assertLogs("ais.ingest", level="ERROR") as captured:
                await asyncio.wait_for(
                    ingest.watchdog({"batch-writer": task}, stop), timeout=5
                )

            self.assertTrue(stop.is_set())
            self.assertTrue(
                any("exited unexpectedly" in line for line in captured.output),
                captured.output,
            )

        asyncio.run(scenario())

    def test_cancelled_critical_task_requests_shutdown(self) -> None:
        async def scenario() -> None:
            stop = asyncio.Event()

            async def idle() -> None:
                await asyncio.Event().wait()

            task = asyncio.create_task(idle(), name="gold-publisher")
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

            with self.assertLogs("ais.ingest", level="ERROR") as captured:
                await asyncio.wait_for(
                    ingest.watchdog({"gold-publisher": task}, stop), timeout=5
                )

            self.assertTrue(stop.is_set())
            self.assertTrue(
                any("was cancelled" in line for line in captured.output),
                captured.output,
            )

        asyncio.run(scenario())

    def test_normal_stop_does_not_flag_a_healthy_task(self) -> None:
        async def scenario() -> None:
            stop = asyncio.Event()

            async def idle() -> None:
                await asyncio.Event().wait()

            task = asyncio.create_task(idle(), name="batch-writer")
            stop.set()
            await asyncio.wait_for(
                ingest.watchdog({"batch-writer": task}, stop), timeout=5
            )

            self.assertFalse(task.done())
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

        asyncio.run(scenario())

    def test_empty_task_map_returns_immediately(self) -> None:
        async def scenario() -> None:
            await asyncio.wait_for(
                ingest.watchdog({}, asyncio.Event()), timeout=5
            )

        asyncio.run(scenario())


class GoldPublisherTest(unittest.TestCase):
    def test_startup_catch_up_runs_before_the_first_interval(self) -> None:
        async def scenario() -> None:
            stop = asyncio.Event()
            publisher = ingest.GoldPublisher(
                _config(transform_interval=60.0), stop
            )
            calls = []

            def fake_cycle() -> None:
                calls.append(1)

            publisher._cycle_sync = fake_cycle  # type: ignore[assignment]

            task = asyncio.create_task(publisher.run())
            await asyncio.sleep(0.05)
            self.assertEqual(len(calls), 1, "catch-up must not wait an interval")

            stop.set()
            await asyncio.wait_for(task, timeout=5)

        asyncio.run(scenario())

    def test_cycle_longer_than_interval_warns_and_is_counted(self) -> None:
        async def scenario() -> None:
            publisher = ingest.GoldPublisher(
                _config(transform_interval=0.01), asyncio.Event()
            )

            def slow_cycle() -> None:
                time.sleep(0.1)

            publisher._cycle_sync = slow_cycle  # type: ignore[assignment]

            with self.assertLogs("ais.ingest", level="WARNING") as captured:
                await asyncio.wait_for(publisher.refresh_once(), timeout=5)

            self.assertEqual(publisher.cycle_overruns, 1)
            self.assertGreaterEqual(publisher.last_cycle_seconds, 0.05)
            self.assertGreaterEqual(publisher.max_cycle_seconds, 0.05)
            self.assertTrue(
                any("exceeding" in line for line in captured.output),
                captured.output,
            )

        asyncio.run(scenario())

    def test_fast_cycle_is_logged_as_info_not_warning(self) -> None:
        async def scenario() -> None:
            publisher = ingest.GoldPublisher(
                _config(transform_interval=60.0), asyncio.Event()
            )

            def fast_cycle() -> None:
                return None

            publisher._cycle_sync = fast_cycle  # type: ignore[assignment]

            with self.assertLogs("ais.ingest", level="INFO") as captured:
                await asyncio.wait_for(publisher.refresh_once(), timeout=5)

            self.assertEqual(publisher.cycle_overruns, 0)
            self.assertFalse(
                any("exceeding" in line for line in captured.output),
                captured.output,
            )

        asyncio.run(scenario())

    def test_cycle_failure_is_logged_and_recorded_not_raised(self) -> None:
        async def scenario() -> None:
            publisher = ingest.GoldPublisher(_config(), asyncio.Event())

            def failing_cycle() -> None:
                raise RuntimeError("database is locked")

            publisher._cycle_sync = failing_cycle  # type: ignore[assignment]

            with self.assertLogs("ais.ingest", level="ERROR"):
                await asyncio.wait_for(publisher.refresh_once(), timeout=5)

            self.assertIn("database is locked", publisher.last_error or "")

        asyncio.run(scenario())

    def test_concurrent_cycles_are_serialised(self) -> None:
        async def scenario() -> None:
            publisher = ingest.GoldPublisher(_config(), asyncio.Event())
            active = 0
            peak = 0

            def slow_cycle() -> None:
                nonlocal active, peak
                active += 1
                peak = max(peak, active)
                time.sleep(0.05)
                active -= 1

            publisher._cycle_sync = slow_cycle  # type: ignore[assignment]

            await asyncio.wait_for(
                asyncio.gather(
                    publisher.refresh_once(), publisher.refresh_once()
                ),
                timeout=5,
            )
            self.assertEqual(peak, 1)

        asyncio.run(scenario())


class AmainIntegrationTest(unittest.TestCase):
    def test_stream_failure_still_drains_and_stops_cleanly(self) -> None:
        """A dead stream task must trigger the full graceful shutdown.

        The watchdog sets the stop event, and the shutdown path must tolerate
        the task's exception instead of re-raising it and skipping the writer
        drain and final close.
        """

        class FailingClient:
            def __init__(self, cfg, sink, stop_event) -> None:
                self._cfg = cfg

            async def run(self) -> None:
                raise RuntimeError("stream crashed")

        async def scenario(cfg) -> None:
            await asyncio.wait_for(ingest.amain(cfg), timeout=15)

        with tempfile.TemporaryDirectory(prefix="ais_amain_") as tmp:
            cfg = _config(
                db_path=os.path.join(tmp, "amain.duckdb"),
                transform_enabled=False,
                batch_window=0.05,
            )
            with patch.object(ingest, "AISStreamClient", FailingClient), patch.object(
                ingest, "_install_signal_handlers", lambda *a, **k: None
            ):
                with self.assertLogs("ais.ingest", level="INFO") as captured:
                    asyncio.run(scenario(cfg))

        messages = "\n".join(captured.output)
        self.assertIn("ais-stream", messages)
        self.assertIn("stream crashed", messages)
        self.assertIn("Shutdown requested; draining buffers", messages)
        self.assertIn("Stopped | persisted=", messages)


if __name__ == "__main__":
    unittest.main()
