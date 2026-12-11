"""Offline tests for the dashboard query layer.

Every test uses a throw-away DuckDB file.  The live serving copy under ``data/``
is never opened.
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from datetime import date

import duckdb
import pandas as pd

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import dashboard.data as data  # noqa: E402
from dashboard_fixture import create_serving_fixture  # noqa: E402


class DashboardDataTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dashboard_data_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "serving.duckdb")
        self._old_path = os.environ.get("DASHBOARD_DB_PATH")
        os.environ["DASHBOARD_DB_PATH"] = self.db_path
        create_serving_fixture(self.db_path)
        self._clear_caches()

    def tearDown(self) -> None:
        self._clear_caches()
        if self._old_path is None:
            os.environ.pop("DASHBOARD_DB_PATH", None)
        else:
            os.environ["DASHBOARD_DB_PATH"] = self._old_path
        self._tmp.cleanup()

    def _clear_caches(self) -> None:
        data.load_date_bounds.clear()
        data.load_freshness.clear()
        data.load_overview.clear()
        data.load_vessel_options.clear()
        data.load_movement.clear()
        data.load_port_filter_options.clear()
        data.load_port_calls.clear()
        data.load_port_directory.clear()
        data.load_fleet_composition.clear()
        data.load_daily_trends.clear()
        data.load_coverage.clear()

    def test_query_df_returns_frame(self) -> None:
        result = data.query_df("SELECT count(*) AS rows FROM fact_position_reports")
        self.assertNotIsInstance(result, data.QueryError)
        self.assertEqual(int(result.loc[0, "rows"]), 3)

    def test_query_df_missing_file(self) -> None:
        os.environ["DASHBOARD_DB_PATH"] = os.path.join(self.tmp, "missing.duckdb")
        result = data.query_df("SELECT 1")
        self.assertIsInstance(result, data.QueryError)
        self.assertIn("Serving database not found", result.message)

    def test_query_df_missing_table(self) -> None:
        result = data.query_df("SELECT * FROM missing_table")
        self.assertIsInstance(result, data.QueryError)
        self.assertIn("Table missing_table is not available", result.message)

    def test_query_df_locked_file(self) -> None:
        con = duckdb.connect(self.db_path)
        try:
            result = data.query_df("SELECT 1")
        finally:
            con.close()
        self.assertIsInstance(result, data.QueryError)
        self.assertIn("being updated", result.message)

    def test_load_date_bounds_spans_fact_tables(self) -> None:
        result = data.load_date_bounds()
        self.assertEqual(result, (date(2024, 1, 1), date(2024, 1, 2)))

    def test_load_freshness_is_global(self) -> None:
        result = data.load_freshness()
        self.assertEqual(result, pd.Timestamp("2024-01-02 00:00:00"))

    def test_overview_uses_half_open_date_range(self) -> None:
        result = data.load_overview(date(2024, 1, 1), date(2024, 1, 1), "")
        self.assertIsInstance(result, data.OverviewData)
        self.assertEqual(result.kpis["positions"], 2)
        self.assertEqual(result.kpis["active_vessels"], 1)
        self.assertEqual(result.kpis["ports_with_calls"], 1)
        self.assertEqual(result.kpis["port_calls"], 1)
        self.assertAlmostEqual(result.kpis["total_distance_nm"], 3.0)
        self.assertEqual(result.kpis["active_days"], 1)

    def test_overview_applies_vessel_search(self) -> None:
        result = data.load_overview(date(2024, 1, 1), date(2024, 1, 2), "BETA")
        self.assertIsInstance(result, data.OverviewData)
        self.assertEqual(result.kpis["positions"], 1)
        self.assertEqual(result.kpis["active_vessels"], 1)
        self.assertEqual(result.kpis["port_calls"], 1)
        self.assertEqual(len(result.latest_positions), 1)
        self.assertEqual(result.latest_positions.loc[0, "vessel_name"], "BETA")
        self.assertEqual(len(result.active_vessels_per_day), 1)
        self.assertEqual(len(result.active_vessels_per_hour), 1)
        self.assertEqual(len(result.positions_per_hour), 1)
        self.assertEqual(len(result.port_calls_per_hour), 1)

    def test_overview_no_match_returns_empty_frames(self) -> None:
        result = data.load_overview(date(2024, 1, 1), date(2024, 1, 2), "ZZZ")
        self.assertIsInstance(result, data.OverviewData)
        self.assertEqual(result.kpis["positions"], 0)
        self.assertEqual(result.kpis["port_calls"], 0)
        self.assertTrue(result.positions_per_hour.empty)
        self.assertTrue(result.positions_per_day.empty)
        self.assertTrue(result.active_vessels_per_hour.empty)
        self.assertTrue(result.active_vessels_per_day.empty)
        self.assertTrue(result.transponder_counts.empty)
        self.assertTrue(result.area_counts.empty)
        self.assertTrue(result.latest_positions.empty)
        self.assertTrue(result.port_calls_per_hour.empty)
        self.assertTrue(result.port_calls_per_day.empty)
        self.assertEqual(
            result.kpis["latest_position"],
            pd.Timestamp("2024-01-02 00:00:00"),
        )


if __name__ == "__main__":
    unittest.main()
