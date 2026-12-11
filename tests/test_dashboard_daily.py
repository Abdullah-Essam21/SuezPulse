"""Offline tests for the Daily trends and coverage data loaders."""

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

ALPHA = "111111111"
BETA = "222222222"
GAMMA = "333333333"


class DashboardDailyTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dashboard_daily_")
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
        data.load_vessel_options.clear()
        data.load_daily_trends.clear()
        data.load_coverage.clear()

    def _trends(
        self,
        start: date = date(2024, 1, 1),
        end: date = date(2024, 1, 2),
        search: str = "",
        mmsi: str = "",
    ) -> data.DailyTrendsData:
        result = data.load_daily_trends(start, end, search, mmsi)
        self.assertIsInstance(result, data.DailyTrendsData)
        return result

    def _coverage(self) -> data.CoverageData:
        result = data.load_coverage()
        self.assertIsInstance(result, data.CoverageData)
        return result

    def _value(self, coverage: pd.DataFrame, check: str) -> str:
        rows = coverage.loc[coverage["Check"] == check, "Value"]
        self.assertEqual(len(rows), 1, check)
        return str(rows.iloc[0])

    def test_kpis_for_all_vessels(self) -> None:
        result = self._trends()
        self.assertEqual(int(result.kpis["active_vessel_days"]), 5)
        self.assertAlmostEqual(float(result.kpis["total_distance_nm"]), 17.0)
        self.assertAlmostEqual(
            float(result.kpis["total_activity_minutes"]), 100.0
        )
        self.assertAlmostEqual(
            float(result.kpis["total_signal_gap_minutes"]), 6.0
        )
        self.assertAlmostEqual(float(result.kpis["average_speed_knots"]), 6.0)
        self.assertEqual(int(result.kpis["port_calls"]), 3)

    def test_kpis_for_selected_vessel(self) -> None:
        alpha = self._trends(mmsi=ALPHA)
        self.assertEqual(int(alpha.kpis["active_vessel_days"]), 2)
        self.assertAlmostEqual(float(alpha.kpis["total_distance_nm"]), 12.0)
        self.assertAlmostEqual(
            float(alpha.kpis["total_activity_minutes"]), 80.0
        )
        self.assertAlmostEqual(
            float(alpha.kpis["total_signal_gap_minutes"]), 5.0
        )
        self.assertAlmostEqual(float(alpha.kpis["average_speed_knots"]), 5.5)
        self.assertEqual(int(alpha.kpis["port_calls"]), 2)

        gamma = self._trends(mmsi=GAMMA)
        self.assertEqual(int(gamma.kpis["active_vessel_days"]), 2)
        self.assertAlmostEqual(float(gamma.kpis["total_distance_nm"]), 2.0)
        self.assertAlmostEqual(
            float(gamma.kpis["total_activity_minutes"]), 10.0
        )
        self.assertAlmostEqual(
            float(gamma.kpis["total_signal_gap_minutes"]), 1.0
        )
        self.assertTrue(pd.isna(gamma.kpis["average_speed_knots"]))
        self.assertEqual(int(gamma.kpis["port_calls"]), 0)

    def test_global_search_with_all_vessels(self) -> None:
        beta = self._trends(search="BETA")
        self.assertEqual(int(beta.kpis["active_vessel_days"]), 1)
        self.assertAlmostEqual(float(beta.kpis["total_distance_nm"]), 3.0)
        self.assertAlmostEqual(
            float(beta.kpis["total_activity_minutes"]), 10.0
        )
        self.assertAlmostEqual(float(beta.kpis["average_speed_knots"]), 7.0)
        self.assertEqual(int(beta.kpis["port_calls"]), 1)
        self.assertEqual(list(beta.top_vessels_by_distance["mmsi"]), [BETA])

    def test_no_search_match_returns_empty_frames(self) -> None:
        result = self._trends(search="ZZZ")
        self.assertEqual(int(result.kpis["active_vessel_days"]), 0)
        self.assertAlmostEqual(float(result.kpis["total_distance_nm"]), 0.0)
        self.assertAlmostEqual(
            float(result.kpis["total_activity_minutes"]), 0.0
        )
        self.assertAlmostEqual(
            float(result.kpis["total_signal_gap_minutes"]), 0.0
        )
        self.assertTrue(pd.isna(result.kpis["average_speed_knots"]))
        self.assertEqual(int(result.kpis["port_calls"]), 0)
        self.assertTrue(result.active_vessels_per_hour.empty)
        self.assertTrue(result.active_vessels_per_day.empty)
        self.assertTrue(result.distance_per_hour.empty)
        self.assertTrue(result.distance_per_day.empty)
        self.assertTrue(result.activity_minutes_per_hour.empty)
        self.assertTrue(result.activity_minutes_per_day.empty)
        self.assertTrue(result.port_calls_per_hour.empty)
        self.assertTrue(result.port_calls_per_day.empty)
        self.assertTrue(result.signal_gap_per_hour.empty)
        self.assertTrue(result.signal_gap_per_day.empty)
        self.assertTrue(result.top_vessels_by_distance.empty)

    def test_date_range_is_half_open(self) -> None:
        first_day = self._trends(
            start=date(2024, 1, 1), end=date(2024, 1, 1)
        )
        self.assertEqual(int(first_day.kpis["active_vessel_days"]), 2)
        self.assertAlmostEqual(float(first_day.kpis["total_distance_nm"]), 12.0)
        self.assertAlmostEqual(
            float(first_day.kpis["total_activity_minutes"]), 70.0
        )
        self.assertAlmostEqual(
            float(first_day.kpis["total_signal_gap_minutes"]), 3.0
        )
        self.assertAlmostEqual(
            float(first_day.kpis["average_speed_knots"]), 5.5
        )
        self.assertEqual(int(first_day.kpis["port_calls"]), 1)

        second_day = self._trends(
            start=date(2024, 1, 2), end=date(2024, 1, 2)
        )
        self.assertEqual(int(second_day.kpis["active_vessel_days"]), 3)
        self.assertAlmostEqual(float(second_day.kpis["total_distance_nm"]), 5.0)
        self.assertAlmostEqual(
            float(second_day.kpis["total_activity_minutes"]), 30.0
        )
        self.assertAlmostEqual(
            float(second_day.kpis["total_signal_gap_minutes"]), 3.0
        )
        self.assertAlmostEqual(
            float(second_day.kpis["average_speed_knots"]), 7.0
        )
        self.assertEqual(int(second_day.kpis["port_calls"]), 2)

    def test_hourly_frames(self) -> None:
        result = self._trends()
        self.assertEqual(
            [int(value) for value in result.active_vessels_per_hour["hour"]],
            [0, 10, 11],
        )
        self.assertEqual(
            list(result.active_vessels_per_hour["hour_label"]),
            ["00:00", "10:00", "11:00"],
        )
        self.assertEqual(
            [
                int(value)
                for value in result.active_vessels_per_hour["active_vessels"]
            ],
            [1, 1, 1],
        )
        self.assertEqual(
            [int(value) for value in result.distance_per_hour["hour"]],
            [0, 10, 11],
        )
        self.assertEqual(
            [
                float(value)
                for value in result.distance_per_hour["distance_nm"]
            ],
            [0.0, 0.0, 0.0],
        )
        activity = dict(
            zip(
                result.activity_minutes_per_hour["movement_type"],
                result.activity_minutes_per_hour["minutes"],
            )
        )
        self.assertAlmostEqual(float(activity["Moving"]), 30.0)
        self.assertAlmostEqual(float(activity["Stationary"]), 30.0)
        self.assertEqual(
            [int(value) for value in result.activity_minutes_per_hour["hour"]],
            [10, 10],
        )
        self.assertEqual(
            [int(value) for value in result.port_calls_per_hour["hour"]],
            [1, 12],
        )
        self.assertEqual(
            [
                int(value)
                for value in result.port_calls_per_hour["port_calls"]
            ],
            [1, 2],
        )
        self.assertEqual(
            [int(value) for value in result.signal_gap_per_hour["hour"]],
            [23],
        )
        self.assertAlmostEqual(
            float(
                result.signal_gap_per_hour.loc[0, "signal_gap_minutes"]
            ),
            60.0,
        )

        alpha = self._trends(mmsi=ALPHA)
        self.assertEqual(
            [
                int(value)
                for value in alpha.port_calls_per_hour["port_calls"]
            ],
            [2],
        )
        self.assertTrue(alpha.signal_gap_per_hour.empty)

    def test_active_vessels_per_day(self) -> None:
        result = self._trends()
        self.assertEqual(len(result.active_vessels_per_day), 2)
        self.assertEqual(
            list(result.active_vessels_per_day["date"]),
            [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")],
        )
        self.assertEqual(
            [int(value) for value in result.active_vessels_per_day["active_vessels"]],
            [2, 3],
        )

        alpha = self._trends(mmsi=ALPHA)
        self.assertEqual(
            [int(value) for value in alpha.active_vessels_per_day["active_vessels"]],
            [1, 1],
        )

    def test_distance_per_day(self) -> None:
        result = self._trends()
        self.assertEqual(
            [float(value) for value in result.distance_per_day["distance_nm"]],
            [12.0, 5.0],
        )

        alpha = self._trends(mmsi=ALPHA)
        self.assertEqual(
            [float(value) for value in alpha.distance_per_day["distance_nm"]],
            [12.0, 0.0],
        )

    def test_activity_minutes_per_day(self) -> None:
        result = self._trends()
        self.assertEqual(len(result.activity_minutes_per_day), 8)
        self.assertEqual(
            list(result.activity_minutes_per_day["movement_type"].unique()),
            ["Moving", "Slow movement", "Stationary", "High speed"],
        )
        first_day = result.activity_minutes_per_day[
            result.activity_minutes_per_day["date"] == pd.Timestamp("2024-01-01")
        ]
        values = dict(
            zip(first_day["movement_type"], first_day["minutes"])
        )
        self.assertAlmostEqual(float(values["Moving"]), 35.0)
        self.assertAlmostEqual(float(values["Slow movement"]), 10.0)
        self.assertAlmostEqual(float(values["Stationary"]), 20.0)
        self.assertAlmostEqual(float(values["High speed"]), 5.0)

    def test_port_calls_per_day(self) -> None:
        result = self._trends()
        self.assertEqual(
            [int(value) for value in result.port_calls_per_day["port_calls"]],
            [1, 2],
        )

        alpha = self._trends(mmsi=ALPHA)
        self.assertEqual(
            [int(value) for value in alpha.port_calls_per_day["port_calls"]],
            [1, 1],
        )

    def test_signal_gap_per_day(self) -> None:
        result = self._trends()
        self.assertEqual(
            [
                float(value)
                for value in result.signal_gap_per_day["signal_gap_minutes"]
            ],
            [3.0, 3.0],
        )

    def test_top_vessels_by_distance(self) -> None:
        result = self._trends()
        self.assertEqual(
            list(result.top_vessels_by_distance["mmsi"]),
            [ALPHA, BETA, GAMMA],
        )
        self.assertEqual(
            list(result.top_vessels_by_distance["vessel_name"]),
            ["ALPHA", "BETA", "GAMMA"],
        )
        self.assertEqual(
            [
                float(value)
                for value in result.top_vessels_by_distance["distance_nm"]
            ],
            [12.0, 3.0, 2.0],
        )

        alpha = self._trends(mmsi=ALPHA)
        self.assertEqual(len(alpha.top_vessels_by_distance), 1)
        self.assertEqual(alpha.top_vessels_by_distance.loc[0, "mmsi"], ALPHA)

    def test_coverage_row_counts_and_shares(self) -> None:
        coverage = self._coverage().coverage
        self.assertEqual(
            list(coverage.columns),
            ["Section", "Check", "Value"],
        )

        expected_rows = {
            "dim_vessel": "3",
            "dim_port": "4",
            "dim_maritime_area": "1",
            "dim_date": "2",
            "fact_position_reports": "3",
            "fact_voyage_updates": "5",
            "fact_vessel_activity": "3",
            "fact_daily_vessel_activity": "5",
            "fact_port_calls": "3",
        }
        for table, value in expected_rows.items():
            self.assertEqual(self._value(coverage, table), value, table)

        self.assertEqual(
            self._value(coverage, "Position date range"),
            "2024-01-01 10:00 to 2024-01-02 00:00 UTC",
        )
        self.assertEqual(
            self._value(coverage, "With maritime area"), "2 (66.7%)"
        )
        self.assertEqual(
            self._value(coverage, "Without maritime area"), "1 (33.3%)"
        )
        self.assertEqual(
            self._value(coverage, "Inside any port radius"), "2 (66.7%)"
        )
        self.assertEqual(
            self._value(coverage, "Outside any port radius"), "1 (33.3%)"
        )
        self.assertEqual(
            self._value(coverage, "With reported speed"), "3 (100.0%)"
        )
        self.assertEqual(
            self._value(coverage, "Without reported speed"), "0 (0.0%)"
        )
        self.assertEqual(self._value(coverage, "Position MMSIs"), "2")
        self.assertEqual(self._value(coverage, "With a name"), "2 (100.0%)")
        self.assertEqual(
            self._value(coverage, "Without a name"), "0 (0.0%)"
        )
        self.assertEqual(
            self._value(coverage, "With resolved ETA"), "4 (80.0%)"
        )
        self.assertEqual(
            self._value(coverage, "Without resolved ETA"), "1 (20.0%)"
        )
        self.assertEqual(
            self._value(coverage, "With destination match"), "1 (33.3%)"
        )
        self.assertEqual(
            self._value(coverage, "Without destination match"), "2 (66.7%)"
        )
        self.assertEqual(
            self._value(coverage, "Non-9-digit MMSIs"), "0"
        )
        self.assertEqual(
            self._value(coverage, "Max position timestamp"),
            "2024-01-02 00:00 UTC",
        )
        self.assertEqual(
            self._value(coverage, "Max vessel updated at"),
            "2024-01-01 00:00 UTC",
        )

    def test_transponder_comparison(self) -> None:
        comparison = self._coverage().transponder_comparison
        self.assertEqual(
            list(comparison.columns),
            [
                "transponder_class",
                "positions",
                "vessels",
                "average_reported_speed_knots",
                "average_calculated_speed_knots",
                "signal_gaps",
                "invalid_movements",
            ],
        )
        self.assertEqual(list(comparison["transponder_class"]), ["A", "B"])

        class_a = comparison.iloc[0]
        self.assertEqual(int(class_a["positions"]), 2)
        self.assertEqual(int(class_a["vessels"]), 1)
        self.assertAlmostEqual(float(class_a["average_reported_speed_knots"]), 5.5)
        self.assertAlmostEqual(
            float(class_a["average_calculated_speed_knots"]), 7.0
        )
        self.assertEqual(int(class_a["signal_gaps"]), 0)
        self.assertEqual(int(class_a["invalid_movements"]), 0)

        class_b = comparison.iloc[1]
        self.assertEqual(int(class_b["positions"]), 1)
        self.assertEqual(int(class_b["vessels"]), 1)
        self.assertAlmostEqual(float(class_b["average_reported_speed_knots"]), 7.0)
        self.assertAlmostEqual(
            float(class_b["average_calculated_speed_knots"]), 6.0
        )
        self.assertEqual(int(class_b["signal_gaps"]), 1)
        self.assertEqual(int(class_b["invalid_movements"]), 1)

    def test_coverage_reflects_missing_name(self) -> None:
        con = duckdb.connect(self.db_path)
        con.execute(
            "UPDATE dim_vessel SET vessel_name = NULL WHERE mmsi = ?",
            [BETA],
        )
        con.close()
        self._clear_caches()

        coverage = self._coverage().coverage
        self.assertEqual(self._value(coverage, "With a name"), "1 (50.0%)")
        self.assertEqual(
            self._value(coverage, "Without a name"), "1 (50.0%)"
        )

    def test_coverage_with_no_positions(self) -> None:
        con = duckdb.connect(self.db_path)
        con.execute("DELETE FROM fact_position_reports")
        con.close()
        self._clear_caches()

        result = self._coverage()
        coverage = result.coverage
        self.assertEqual(self._value(coverage, "fact_position_reports"), "0")
        self.assertEqual(
            self._value(coverage, "Position date range"), "No data"
        )
        self.assertEqual(
            self._value(coverage, "With maritime area"), "0 (n/a)"
        )
        self.assertEqual(
            self._value(coverage, "With reported speed"), "0 (n/a)"
        )
        self.assertEqual(self._value(coverage, "Position MMSIs"), "0")
        self.assertTrue(result.transponder_comparison.empty)

    def test_coverage_missing_table_returns_error(self) -> None:
        con = duckdb.connect(self.db_path)
        con.execute("DROP TABLE dim_port")
        con.close()
        self._clear_caches()

        result = data.load_coverage()
        self.assertIsInstance(result, data.QueryError)
        self.assertIn(
            "Table dim_port is not available",
            result.message,
        )


if __name__ == "__main__":
    unittest.main()
