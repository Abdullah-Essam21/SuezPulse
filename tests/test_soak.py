"""Offline tests for the Phase 6 soak harness.

Every test runs against temporary databases.  The live warehouse under
``data/`` is never opened; the safety tests only exercise the path guard.
Run with::

    python -m unittest discover -s tests -p test_soak.py -v
"""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

import duckdb

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import publish  # noqa: E402
import quality  # noqa: E402
import settings  # noqa: E402
import soak  # noqa: E402

DIM_DATE_DDL = """
CREATE TABLE dim_date (
    date_key     INTEGER PRIMARY KEY,
    date         DATE NOT NULL,
    year         INTEGER NOT NULL,
    quarter      INTEGER NOT NULL,
    month        INTEGER NOT NULL,
    month_name   VARCHAR NOT NULL,
    week         INTEGER NOT NULL,
    day_of_month INTEGER NOT NULL,
    day_of_week  INTEGER NOT NULL,
    day_name     VARCHAR NOT NULL,
    is_weekend   BOOLEAN NOT NULL
)
"""


def _insert_dim_date(con: duckdb.DuckDBPyConnection, keys) -> None:
    for key in keys:
        con.execute(
            """
            INSERT INTO dim_date
            VALUES (?, DATE '2024-06-01', 2024, 2, 6, 'June', 22, 1, 6,
                    'Saturday', TRUE)
            """,
            [key],
        )


class SoakSafetyTest(unittest.TestCase):
    def test_refuses_the_live_warehouse_and_serving_artifacts(self) -> None:
        for path in (settings.DEFAULT_DB_PATH, settings.DEFAULT_SERVING_DB):
            with self.assertRaises(soak.UnsafePathError):
                soak.assert_safe_path(path)

    def test_allows_a_temporary_database(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_safety_") as tmp:
            target = os.path.join(tmp, "soak.duckdb")
            self.assertEqual(soak.assert_safe_path(target), os.path.abspath(target))

    def test_protected_paths_are_absolute_and_include_the_live_files(self) -> None:
        protected = soak.protected_paths()
        self.assertTrue(protected)
        for path in protected:
            self.assertTrue(os.path.isabs(path))
        self.assertIn(
            os.path.abspath(os.path.join(PROJECT_ROOT, settings.DEFAULT_DB_PATH)),
            protected,
        )

    def test_run_soak_refuses_a_protected_path_before_creating_it(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_safety_") as tmp:
            protected = os.path.join(tmp, "live.duckdb")
            with mock.patch.object(
                soak, "protected_paths", return_value=(protected,)
            ):
                with self.assertRaises(soak.UnsafePathError):
                    soak.run_soak(
                        protected,
                        days=1,
                        regions=("singapore",),
                        vessels_per_region=1,
                        cycles_per_day=1,
                        publish_mode=publish.MODE_NONE,
                        compare_full_refresh=False,
                    )
            self.assertFalse(os.path.exists(protected))

    def test_cli_refuses_a_protected_path(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_safety_") as tmp:
            protected = os.path.join(tmp, "live.duckdb")
            with mock.patch.object(
                soak, "protected_paths", return_value=(protected,)
            ):
                with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    code = soak.main(
                        [
                            "--db",
                            protected,
                            "--days",
                            "1",
                            "--regions",
                            "singapore",
                            "--vessels-per-region",
                            "1",
                            "--cycles-per-day",
                            "1",
                            "--publish",
                            "none",
                            "--no-compare",
                        ]
                    )
            self.assertEqual(code, soak.EXIT_UNSAFE)
            self.assertFalse(os.path.exists(protected))


class SoakFixtureTest(unittest.TestCase):
    def setUp(self) -> None:
        self.regions = soak._resolve_regions(("singapore", "rotterdam"))

    def test_batches_are_deterministic(self) -> None:
        first = soak.build_batches(
            days=2,
            regions=self.regions,
            vessels_per_region=2,
            seed=7,
        )
        second = soak.build_batches(
            days=2,
            regions=self.regions,
            vessels_per_region=2,
            seed=7,
        )
        self.assertEqual(first, second)

        different = soak.build_batches(
            days=2,
            regions=self.regions,
            vessels_per_region=2,
            seed=8,
        )
        self.assertNotEqual(first, different)

    def test_fixture_covers_regions_and_both_transponder_classes(self) -> None:
        batches = soak.build_batches(
            days=1,
            regions=self.regions,
            vessels_per_region=2,
            seed=1,
        )
        message_types = {row[1] for batch in batches for row in batch.rows}
        self.assertIn("PositionReport", message_types)
        self.assertIn("StandardClassBPositionReport", message_types)
        self.assertIn("ShipStaticData", message_types)
        self.assertIn("StaticDataReport", message_types)

        mmsis = {
            json.loads(row[2])["MetaData"]["MMSI"]
            for batch in batches
            for row in batch.rows
        }
        self.assertEqual(len(mmsis), 4)  # two regions x two vessels

    def test_catch_up_batch_arrives_after_the_last_regular_batch(self) -> None:
        batches = soak.build_batches(
            days=2,
            regions=self.regions,
            vessels_per_region=1,
            seed=1,
        )
        catch_up = soak.build_catch_up_batch(
            days=2,
            regions=self.regions,
            vessels_per_region=1,
            seed=1,
        )
        self.assertGreater(catch_up.received_at, batches[-1].received_at)
        self.assertEqual(len(catch_up.rows), len(self.regions))

    def test_grouping_preserves_every_batch_in_order(self) -> None:
        batches = soak.build_batches(
            days=3,
            regions=self.regions,
            vessels_per_region=1,
            seed=1,
        )
        groups = soak._group_batches(batches, days=3, cycles_per_day=3)
        self.assertEqual(len(groups), 9)
        self.assertEqual(
            [batch for group in groups for batch in group],
            batches,
        )

    def test_unknown_region_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            soak._resolve_regions(("atlantis",))


class SoakComparisonTest(unittest.TestCase):
    def _database(self, tmp: str, name: str, keys) -> duckdb.DuckDBPyConnection:
        path = os.path.join(tmp, f"{name}.duckdb")
        con = duckdb.connect(path)
        con.execute(DIM_DATE_DDL)
        _insert_dim_date(con, keys)
        return con

    def test_fingerprint_is_order_independent(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_cmp_") as tmp:
            left = self._database(tmp, "left", [1, 2, 3])
            right = self._database(tmp, "right", [3, 1, 2])
            try:
                sql = soak.COMPARISON_SQL["dim_date"]
                self.assertEqual(
                    soak._fingerprint(left, sql),
                    soak._fingerprint(right, sql),
                )
            finally:
                left.close()
                right.close()

    def test_compare_databases_detects_a_difference(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_cmp_") as tmp:
            left = self._database(tmp, "left", [1, 2])
            right = self._database(tmp, "right", [1, 2, 3])
            try:
                comparison = soak.compare_databases(left, right)
                self.assertFalse(comparison["all_match"])
                self.assertFalse(comparison["tables"]["dim_date"]["match"])
            finally:
                left.close()
                right.close()

    def test_compare_databases_matches_identical_content(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_cmp_") as tmp:
            left = self._database(tmp, "left", [1, 2])
            right = self._database(tmp, "right", [2, 1])
            try:
                comparison = soak.compare_databases(left, right)
                self.assertTrue(comparison["tables"]["dim_date"]["match"])
            finally:
                left.close()
                right.close()


class SoakRunTest(unittest.TestCase):
    def test_small_soak_passes_and_verifies_every_layer(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_run_") as tmp:
            db_path = os.path.join(tmp, "soak.duckdb")
            report = soak.run_soak(
                db_path,
                days=1,
                regions=("singapore", "rotterdam"),
                vessels_per_region=2,
                cycles_per_day=2,
                publish_mode=publish.MODE_DUCKDB,
                compare_full_refresh=True,
            )

            self.assertEqual(report["status"], "PASS", report.get("errors"))
            self.assertTrue(
                all(item["ok"] for item in report["criteria"]),
                [item for item in report["criteria"] if not item["ok"]],
            )
            self.assertEqual(report["quality"]["status"], quality.PASS)
            self.assertTrue(report["comparison"]["all_match"])
            self.assertEqual(report["port_calls"]["total"], 4)
            self.assertEqual(report["port_calls"]["by_region"], {"SGSIN": 2, "NLRTM": 2})
            self.assertEqual(report["counts"]["fact_position_reports"], 36)
            self.assertEqual(report["counts"]["fact_port_calls"], 4)
            self.assertTrue(report["prune"]["plan"]["clamped"])
            self.assertEqual(
                report["prune"]["preserved_unprocessed"], 4
            )
            self.assertTrue(report["publish"]["ok"])
            self.assertTrue(os.path.exists(report["publish"]["artifact"]))
            live_path = os.path.abspath(
                os.path.join(PROJECT_ROOT, settings.DEFAULT_DB_PATH)
            )
            self.assertNotEqual(report["database"], live_path)

    def test_existing_database_is_refused_without_overwrite(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_run_") as tmp:
            db_path = os.path.join(tmp, "soak.duckdb")
            with open(db_path, "wb") as handle:
                handle.write(b"not a database")
            with self.assertRaises(FileExistsError):
                soak.run_soak(
                    db_path,
                    days=1,
                    regions=("singapore",),
                    vessels_per_region=1,
                    cycles_per_day=1,
                    publish_mode=publish.MODE_NONE,
                    compare_full_refresh=False,
                )

    def test_invalid_prune_days_is_rejected_before_creating_a_database(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_run_") as tmp:
            db_path = os.path.join(tmp, "soak.duckdb")
            for value in (0, -1, float("nan"), float("inf")):
                with self.assertRaises(ValueError):
                    soak.run_soak(
                        db_path,
                        days=1,
                        regions=("singapore",),
                        vessels_per_region=1,
                        cycles_per_day=1,
                        prune_days=value,
                        publish_mode=publish.MODE_NONE,
                        compare_full_refresh=False,
                    )
            self.assertFalse(os.path.exists(db_path))

    def test_unknown_publish_mode_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_run_") as tmp:
            with self.assertRaises(ValueError):
                soak.run_soak(
                    os.path.join(tmp, "soak.duckdb"),
                    days=1,
                    regions=("singapore",),
                    vessels_per_region=1,
                    cycles_per_day=1,
                    publish_mode="ftp",
                    compare_full_refresh=False,
                )

    def test_cli_writes_a_json_report_and_cleans_the_temporary_database(self) -> None:
        with tempfile.TemporaryDirectory(prefix="ais_soak_cli_") as tmp:
            report_path = os.path.join(tmp, "report.json")
            stdout = io.StringIO()
            with redirect_stdout(stdout), redirect_stderr(io.StringIO()):
                code = soak.main(
                    [
                        "--days",
                        "1",
                        "--regions",
                        "singapore",
                        "--vessels-per-region",
                        "1",
                        "--cycles-per-day",
                        "1",
                        "--publish",
                        "none",
                        "--no-compare",
                        "--report",
                        report_path,
                    ]
                )
            self.assertEqual(code, soak.EXIT_OK)
            self.assertTrue(os.path.exists(report_path))
            with open(report_path, encoding="utf-8") as handle:
                report = json.load(handle)
            self.assertEqual(report["status"], "PASS")
            self.assertFalse(os.path.exists(report["database"]))
            self.assertIn("Soak: PASS", stdout.getvalue())


if __name__ == "__main__":
    unittest.main()
