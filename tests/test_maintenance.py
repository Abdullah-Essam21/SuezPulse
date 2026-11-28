"""Offline tests for the opt-in retention/maintenance CLI (hardening Phase 5).

Every test runs against a throw-away DuckDB file, so the live warehouse under
``data/`` is never opened or pruned.  Run with::

    python -m unittest discover -s tests -p test_maintenance.py
"""

from __future__ import annotations

import io
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from unittest import mock

import duckdb

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import maintenance  # noqa: E402
import transform  # noqa: E402

NOW = datetime(2026, 6, 1, 12, 0, 0)


class MaintenanceTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_maintenance_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "warehouse.duckdb")

        con = duckdb.connect(self.db_path)
        try:
            con.execute(
                """
                CREATE TABLE raw_ais_stream (
                    received_at  TIMESTAMP,
                    message_type VARCHAR,
                    raw_json     VARCHAR
                )
                """
            )
            con.execute(
                """
                CREATE TABLE dead_letter_queue (
                    received_at TIMESTAMP,
                    error       VARCHAR,
                    raw_payload VARCHAR
                )
                """
            )
            con.execute(
                """
                CREATE TABLE transform_state (
                    pipeline         VARCHAR PRIMARY KEY,
                    last_received_at TIMESTAMP,
                    updated_at       TIMESTAMP
                )
                """
            )
            con.execute("CHECKPOINT")
        finally:
            con.close()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    # -- fixture helpers ---------------------------------------------------- #

    def _connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(self.db_path)

    def _insert_bronze(self, *timestamps: datetime) -> None:
        con = self._connect()
        try:
            con.executemany(
                "INSERT INTO raw_ais_stream (received_at, message_type, raw_json) "
                "VALUES (?, 'PositionReport', '{}')",
                [(ts,) for ts in timestamps],
            )
            con.execute("CHECKPOINT")
        finally:
            con.close()

    def _insert_dead_letter(self, *timestamps: datetime) -> None:
        con = self._connect()
        try:
            con.executemany(
                "INSERT INTO dead_letter_queue (received_at, error, raw_payload) "
                "VALUES (?, 'boom', '{}')",
                [(ts,) for ts in timestamps],
            )
            con.execute("CHECKPOINT")
        finally:
            con.close()

    def _set_watermark(self, value) -> None:
        con = self._connect()
        try:
            con.execute(
                """
                INSERT INTO transform_state (pipeline, last_received_at, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT (pipeline) DO UPDATE SET
                    last_received_at = EXCLUDED.last_received_at
                """,
                [transform.PIPELINE_NAME, value, NOW],
            )
            con.execute("CHECKPOINT")
        finally:
            con.close()

    def _now(self) -> datetime:
        """Real naive-UTC now, matching what the CLI uses."""
        return datetime.now(timezone.utc).replace(tzinfo=None)

    def _bronze_timestamps(self) -> list[datetime]:
        con = self._connect()
        try:
            return [
                row[0]
                for row in con.execute(
                    "SELECT received_at FROM raw_ais_stream ORDER BY received_at"
                ).fetchall()
            ]
        finally:
            con.close()

    def _run_main(self, argv: list[str]) -> tuple[int, str, str]:
        """Call ``main`` without configuring logging or reading a real .env."""
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(maintenance.settings, "setup_logging"), mock.patch.object(
            maintenance, "load_dotenv"
        ), redirect_stdout(out), redirect_stderr(err):
            code = maintenance.main(argv)
        return code, out.getvalue(), err.getvalue()

    # -- helpers and reporting --------------------------------------------- #

    def test_human_formats_byte_counts(self) -> None:
        self.assertEqual(maintenance._human(0), "0.0 B")
        self.assertEqual(maintenance._human(1023), "1023.0 B")
        self.assertEqual(maintenance._human(1024), "1.0 KB")
        self.assertEqual(maintenance._human(1024**2), "1.0 MB")
        self.assertEqual(maintenance._human(1024**3), "1.0 GB")

    def test_build_report_summarises_bronze_dead_letter_and_watermark(self) -> None:
        self._insert_bronze(NOW - timedelta(days=40), NOW - timedelta(days=1))
        self._insert_dead_letter(NOW - timedelta(days=2))
        self._set_watermark(NOW)

        con = self._connect()
        try:
            report = maintenance.build_report(con, self.db_path)
        finally:
            con.close()

        self.assertEqual(report["db_path"], os.path.abspath(self.db_path))
        self.assertGreater(report["db_bytes"], 0)
        self.assertGreaterEqual(report["wal_bytes"], 0)
        self.assertGreater(report["blocks"]["block_size"], 0)
        self.assertEqual(report["bronze"]["rows"], 2)
        self.assertEqual(report["dead_letter"]["rows"], 1)
        self.assertEqual(report["watermark"], NOW)
        names = {table["name"] for table in report["tables"]}
        self.assertIn(maintenance.BRONZE_TABLE, names)

    def test_print_report_renders_a_human_summary(self) -> None:
        self._insert_bronze(NOW)
        self._set_watermark(NOW)

        con = self._connect()
        try:
            report = maintenance.build_report(con, self.db_path)
            out = io.StringIO()
            with redirect_stdout(out):
                maintenance.print_report(report)
        finally:
            con.close()

        text = out.getvalue()
        self.assertIn("Warehouse:", text)
        self.assertIn("database file", text)
        self.assertIn("write-ahead log", text)
        self.assertIn("Bronze:", text)
        self.assertIn(maintenance.BRONZE_TABLE, text)
        self.assertIn("transform watermark", text)
        self.assertIn("Largest tables", text)

    # -- planning ----------------------------------------------------------- #

    def test_plan_prune_uses_the_requested_cutoff_when_the_watermark_is_newer(
        self,
    ) -> None:
        old = NOW - timedelta(days=40)
        edge = NOW - timedelta(days=30)
        recent = NOW - timedelta(days=1)
        self._insert_bronze(old, edge, recent)
        self._set_watermark(NOW)

        con = self._connect()
        try:
            plan = maintenance.plan_prune(con, 30, now=NOW)
        finally:
            con.close()

        self.assertEqual(plan["status"], "ready")
        self.assertFalse(plan["clamped"])
        self.assertEqual(plan["requested_cutoff"], edge)
        self.assertEqual(plan["effective_cutoff"], edge)
        self.assertEqual(plan["rows"], 1)  # only ``old`` is strictly older
        self.assertEqual(plan["bronze_rows"], 3)

    def test_plan_prune_clamps_the_cutoff_to_an_older_watermark(self) -> None:
        old = NOW - timedelta(days=60)
        unprocessed = NOW - timedelta(days=45)
        recent = NOW - timedelta(days=1)
        self._insert_bronze(old, unprocessed, recent)
        self._set_watermark(unprocessed)

        con = self._connect()
        try:
            plan = maintenance.plan_prune(con, 30, now=NOW)
        finally:
            con.close()

        self.assertTrue(plan["clamped"])
        self.assertEqual(plan["watermark"], unprocessed)
        self.assertEqual(plan["requested_cutoff"], NOW - timedelta(days=30))
        self.assertEqual(plan["effective_cutoff"], unprocessed)
        self.assertEqual(plan["rows"], 1)  # ``unprocessed`` is kept

    def test_plan_prune_never_deletes_rows_at_the_watermark(self) -> None:
        at_watermark = NOW - timedelta(days=90)
        self._insert_bronze(at_watermark)
        self._set_watermark(at_watermark)

        con = self._connect()
        try:
            plan = maintenance.plan_prune(con, 1, now=NOW)
        finally:
            con.close()

        # The requested cutoff is far newer than the watermark, so the plan is
        # clamped.  The row that defines the watermark is processed but kept.
        self.assertTrue(plan["clamped"])
        self.assertEqual(plan["effective_cutoff"], at_watermark)
        self.assertEqual(plan["rows"], 0)

    def test_plan_prune_refuses_when_bronze_has_rows_but_no_watermark(self) -> None:
        self._insert_bronze(NOW - timedelta(days=90))

        con = self._connect()
        try:
            plan = maintenance.plan_prune(con, 30, now=NOW)
        finally:
            con.close()

        self.assertEqual(plan["status"], "no_watermark")
        self.assertIsNone(plan["watermark"])
        self.assertEqual(plan["rows"], 0)
        self.assertIn("transform.py", plan["reason"])

    def test_plan_prune_refuses_a_null_watermark(self) -> None:
        self._insert_bronze(NOW - timedelta(days=90))
        self._set_watermark(None)

        con = self._connect()
        try:
            plan = maintenance.plan_prune(con, 30, now=NOW)
        finally:
            con.close()

        self.assertEqual(plan["status"], "no_watermark")
        self.assertEqual(plan["rows"], 0)

    def test_plan_prune_allows_an_empty_bronze_table_without_a_watermark(self) -> None:
        con = self._connect()
        try:
            plan = maintenance.plan_prune(con, 30, now=NOW)
        finally:
            con.close()

        self.assertEqual(plan["status"], "ready")
        self.assertEqual(plan["bronze_rows"], 0)
        self.assertEqual(plan["rows"], 0)
        self.assertEqual(plan["effective_cutoff"], NOW - timedelta(days=30))

    def test_plan_prune_handles_a_missing_bronze_table(self) -> None:
        con = self._connect()
        try:
            con.execute("DROP TABLE raw_ais_stream")
            plan = maintenance.plan_prune(con, 30, now=NOW)
        finally:
            con.close()

        self.assertEqual(plan["status"], "no_table")
        self.assertEqual(plan["rows"], 0)

    def test_plan_prune_accepts_an_aware_now(self) -> None:
        self._insert_bronze(NOW - timedelta(days=40))
        self._set_watermark(NOW)

        aware_now = NOW.replace(tzinfo=timezone.utc)
        con = self._connect()
        try:
            plan = maintenance.plan_prune(con, 30, now=aware_now)
        finally:
            con.close()

        self.assertIsNone(plan["requested_cutoff"].tzinfo)
        self.assertEqual(plan["requested_cutoff"], NOW - timedelta(days=30))
        self.assertEqual(plan["rows"], 1)

    # -- applying ----------------------------------------------------------- #

    def test_apply_prune_deletes_only_the_planned_rows(self) -> None:
        old = NOW - timedelta(days=40)
        kept = NOW - timedelta(days=10)
        self._insert_bronze(old, kept)
        self._set_watermark(NOW)

        con = self._connect()
        try:
            plan = maintenance.plan_prune(con, 30, now=NOW)
            deleted = maintenance.apply_prune(con, plan)
            con.execute("CHECKPOINT")
        finally:
            con.close()

        self.assertEqual(deleted, 1)
        self.assertEqual(self._bronze_timestamps(), [kept])

    def test_apply_prune_is_a_noop_for_a_non_ready_plan(self) -> None:
        self._insert_bronze(NOW - timedelta(days=90))

        con = self._connect()
        try:
            plan = maintenance.plan_prune(con, 30, now=NOW)
            deleted = maintenance.apply_prune(con, plan)
        finally:
            con.close()

        self.assertEqual(plan["status"], "no_watermark")
        self.assertEqual(deleted, 0)
        self.assertEqual(len(self._bronze_timestamps()), 1)

    # -- CLI ---------------------------------------------------------------- #

    def test_main_report_only_writes_nothing_and_opens_read_only(self) -> None:
        self._insert_bronze(NOW - timedelta(days=40), NOW - timedelta(days=1))
        self._set_watermark(NOW)

        real_connect = duckdb.connect
        modes: list[bool] = []

        def fake_connect(*args, **kwargs):
            modes.append(kwargs.get("read_only"))
            return real_connect(*args, **kwargs)

        with mock.patch.object(maintenance.duckdb, "connect", side_effect=fake_connect):
            code, out, err = self._run_main(["--db", self.db_path])

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertEqual(modes, [True])
        self.assertIn("Warehouse:", out)
        self.assertEqual(err, "")
        self.assertEqual(len(self._bronze_timestamps()), 2)

    def test_main_dry_run_reports_the_plan_without_deleting(self) -> None:
        now = self._now()
        self._insert_bronze(now - timedelta(days=40), now - timedelta(days=1))
        self._set_watermark(now)

        with mock.patch.object(
            maintenance, "checkpoint", wraps=maintenance.checkpoint
        ) as checkpoint:
            code, out, err = self._run_main(
                ["--db", self.db_path, "--prune-bronze", "--dry-run"]
            )

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertIn("Retention plan:", out)
        self.assertIn("Dry run - nothing was deleted.", out)
        checkpoint.assert_not_called()
        self.assertEqual(err, "")
        self.assertEqual(len(self._bronze_timestamps()), 2)

    def test_main_prune_with_yes_deletes_and_checkpoints(self) -> None:
        now = self._now()
        old = now - timedelta(days=40)
        recent = now - timedelta(days=1)
        self._insert_bronze(old, recent)
        self._set_watermark(now)

        with mock.patch.object(
            maintenance, "checkpoint", wraps=maintenance.checkpoint
        ) as checkpoint:
            code, out, err = self._run_main(
                ["--db", self.db_path, "--prune-bronze", "--days", "30", "--yes"]
            )

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertIn("Deleted 1 rows", out)
        self.assertIn("Checkpoint complete", out)
        checkpoint.assert_called_once()
        self.assertEqual(err, "")
        self.assertEqual(self._bronze_timestamps(), [recent])

    def test_main_prune_aborts_when_the_prompt_is_declined(self) -> None:
        now = self._now()
        self._insert_bronze(now - timedelta(days=40))
        self._set_watermark(now)

        with mock.patch("builtins.input", return_value="n"):
            code, out, err = self._run_main(["--db", self.db_path, "--prune-bronze"])

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertIn("Aborted - nothing was deleted.", out)
        self.assertEqual(err, "")
        self.assertEqual(len(self._bronze_timestamps()), 1)

    def test_main_prune_accepts_a_yes_prompt(self) -> None:
        now = self._now()
        self._insert_bronze(now - timedelta(days=40))
        self._set_watermark(now)

        with mock.patch("builtins.input", return_value="y"):
            code, out, err = self._run_main(["--db", self.db_path, "--prune-bronze"])

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertIn("Deleted 1 rows", out)
        self.assertEqual(err, "")
        self.assertEqual(self._bronze_timestamps(), [])

    def test_main_refuses_to_prune_without_a_watermark(self) -> None:
        self._insert_bronze(NOW - timedelta(days=90))

        code, out, err = self._run_main(
            ["--db", self.db_path, "--prune-bronze", "--yes"]
        )

        self.assertEqual(code, maintenance.EXIT_FAILED)
        self.assertIn("Refusing to prune", err)
        self.assertEqual(len(self._bronze_timestamps()), 1)

    def test_main_warns_when_the_cutoff_is_clamped(self) -> None:
        now = self._now()
        old = now - timedelta(days=60)
        unprocessed = now - timedelta(days=45)
        self._insert_bronze(old, unprocessed)
        self._set_watermark(unprocessed)

        code, out, err = self._run_main(
            ["--db", self.db_path, "--prune-bronze", "--days", "30", "--yes"]
        )

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertIn("WARNING: the transform watermark", out)
        self.assertIn("Deleted 1 rows", out)
        self.assertEqual(err, "")
        self.assertEqual(self._bronze_timestamps(), [unprocessed])

    def test_main_checkpoint_only_flushes_the_wal(self) -> None:
        self._insert_bronze(NOW)
        self._set_watermark(NOW)

        with mock.patch.object(
            maintenance, "checkpoint", wraps=maintenance.checkpoint
        ) as checkpoint:
            code, out, err = self._run_main(["--db", self.db_path, "--checkpoint"])

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertIn("Checkpoint complete", out)
        checkpoint.assert_called_once()
        self.assertEqual(err, "")

    def test_main_dry_run_checkpoint_is_skipped(self) -> None:
        self._insert_bronze(NOW)
        self._set_watermark(NOW)

        with mock.patch.object(
            maintenance, "checkpoint", wraps=maintenance.checkpoint
        ) as checkpoint:
            code, out, err = self._run_main(
                ["--db", self.db_path, "--checkpoint", "--dry-run"]
            )

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertIn("Dry run - checkpoint skipped.", out)
        checkpoint.assert_not_called()
        self.assertEqual(err, "")

    def test_main_reports_nothing_to_prune_for_a_missing_bronze_table(self) -> None:
        con = self._connect()
        try:
            con.execute("DROP TABLE raw_ais_stream")
            con.execute("CHECKPOINT")
        finally:
            con.close()

        code, out, err = self._run_main(
            ["--db", self.db_path, "--prune-bronze", "--yes"]
        )

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertIn("Bronze table does not exist", out)
        self.assertEqual(err, "")

    def test_main_returns_usage_for_a_missing_database(self) -> None:
        missing = os.path.join(self.tmp, "absent.duckdb")
        code, out, err = self._run_main(["--db", missing])

        self.assertEqual(code, maintenance.EXIT_USAGE)
        self.assertIn("Database not found", err)

    def test_main_returns_locked_when_the_database_cannot_be_opened(self) -> None:
        with mock.patch.object(
            maintenance.duckdb,
            "connect",
            side_effect=duckdb.IOException("Conflicting lock is held"),
        ):
            code, out, err = self._run_main(["--db", self.db_path])

        self.assertEqual(code, maintenance.EXIT_LOCKED)
        self.assertIn("Stop the ingestion daemon first", err)

    def test_main_returns_failed_for_an_unexpected_open_error(self) -> None:
        with mock.patch.object(
            maintenance.duckdb, "connect", side_effect=RuntimeError("boom")
        ):
            code, out, err = self._run_main(["--db", self.db_path])

        self.assertEqual(code, maintenance.EXIT_FAILED)
        self.assertIn("Cannot open", err)

    def test_main_days_requires_prune_bronze(self) -> None:
        with redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as caught:
                maintenance.main(["--db", self.db_path, "--days", "10"])
        self.assertEqual(caught.exception.code, 2)

    def test_main_rejects_invalid_days(self) -> None:
        for value in ("0", "-1", "nan", "inf"):
            with redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as caught:
                    maintenance.main(
                        ["--db", self.db_path, "--prune-bronze", "--days", value]
                    )
            self.assertEqual(caught.exception.code, 2)

        # The planner rejects the same values when called as an API.
        con = self._connect()
        try:
            for value in (0, -1, float("nan"), float("inf")):
                with self.assertRaises(ValueError):
                    maintenance.plan_prune(con, value, now=NOW)
        finally:
            con.close()

    def test_main_falls_back_to_the_environment_path(self) -> None:
        self._insert_bronze(NOW)
        self._set_watermark(NOW)

        with mock.patch.dict(os.environ, {"AIS_DB_PATH": self.db_path}):
            code, out, err = self._run_main([])

        self.assertEqual(code, maintenance.EXIT_OK)
        self.assertIn(os.path.abspath(self.db_path), out)
        self.assertEqual(err, "")


if __name__ == "__main__":
    unittest.main(verbosity=2)
