"""Offline tests for the Vessel movement data loaders."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from datetime import date

import pandas as pd

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import dashboard.data as data  # noqa: E402
from dashboard_fixture import create_serving_fixture  # noqa: E402

ALPHA = "111111111"
BETA = "222222222"
GAMMA = "333333333"
MISSING = "999999999"


class DashboardMovementTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dashboard_movement_")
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
        data.load_movement.clear()

    def _movement(
        self,
        start: date = date(2024, 1, 1),
        end: date = date(2024, 1, 2),
        search: str = "",
        mmsi: str = ALPHA,
        transponder_class: str = "All",
    ) -> data.MovementData:
        result = data.load_movement(
            start, end, search, mmsi, transponder_class
        )
        self.assertIsInstance(result, data.MovementData)
        return result

    def test_vessel_options_follow_search(self) -> None:
        self.assertEqual(len(data.load_vessel_options("")), 3)
        self.assertEqual(
            [option["mmsi"] for option in data.load_vessel_options("ALPHA")],
            [ALPHA],
        )
        self.assertEqual(
            [option["mmsi"] for option in data.load_vessel_options("222")],
            [BETA],
        )
        self.assertEqual(data.load_vessel_options("ZZZ"), [])

    def test_vessel_options_label_includes_name_and_mmsi(self) -> None:
        options = data.load_vessel_options("ALPHA")
        self.assertEqual(options[0]["label"], "ALPHA (111111111)")

    def test_movement_kpis_and_quality_for_vessel(self) -> None:
        result = self._movement()
        self.assertEqual(result.kpis["positions"], 2)
        self.assertAlmostEqual(result.kpis["observed_distance_nm"], 3.0)
        self.assertAlmostEqual(result.kpis["average_speed_knots"], 5.5)
        self.assertAlmostEqual(result.kpis["maximum_speed_knots"], 6.0)
        self.assertEqual(result.kpis["signal_gaps"], 0)
        self.assertEqual(result.kpis["invalid_movements"], 0)

        self.assertEqual(result.quality["positions"], 2)
        self.assertAlmostEqual(
            result.quality["median_speed_difference_knots"], 1.0
        )
        self.assertAlmostEqual(
            result.quality["p95_absolute_speed_difference_knots"], 1.0
        )
        self.assertEqual(
            result.quality["speed_difference_over_5_knots"], 0
        )
        self.assertEqual(result.quality["signal_gaps"], 0)
        self.assertEqual(result.quality["invalid_movements"], 0)

    def test_positions_are_ordered_and_hide_surrogate_keys(self) -> None:
        result = self._movement()
        self.assertEqual(len(result.positions), 2)
        self.assertNotIn("report_id", result.positions.columns)
        timestamps = list(result.positions["timestamp_utc"])
        self.assertEqual(timestamps, sorted(timestamps))
        self.assertEqual(len(result.activity_segments), 2)
        self.assertNotIn("activity_id", result.activity_segments.columns)

    def test_single_position_vessel_is_not_empty(self) -> None:
        result = self._movement(
            start=date(2024, 1, 2), end=date(2024, 1, 2), mmsi=BETA
        )
        self.assertEqual(result.kpis["positions"], 1)
        self.assertAlmostEqual(result.kpis["observed_distance_nm"], 3.0)
        self.assertEqual(result.kpis["signal_gaps"], 1)
        self.assertEqual(result.kpis["invalid_movements"], 1)
        self.assertEqual(len(result.positions), 1)
        self.assertEqual(len(result.activity_segments), 1)
        self.assertEqual(
            float(result.activity_segments.loc[0, "duration_minutes"]), 0.0
        )

    def test_vessel_without_positions_returns_empty_views(self) -> None:
        result = self._movement(mmsi=GAMMA)
        self.assertEqual(result.kpis["positions"], 0)
        self.assertEqual(result.kpis["observed_distance_nm"], 0.0)
        self.assertTrue(pd.isna(result.kpis["average_speed_knots"]))
        self.assertTrue(pd.isna(result.kpis["maximum_speed_knots"]))
        self.assertEqual(result.quality["positions"], 0)
        self.assertTrue(
            pd.isna(result.quality["median_speed_difference_knots"])
        )
        self.assertTrue(result.positions.empty)
        self.assertTrue(result.activity_segments.empty)

    def test_activity_segments_overlap_the_date_range(self) -> None:
        result = self._movement(
            start=date(2024, 1, 2), end=date(2024, 1, 2), mmsi=ALPHA
        )
        self.assertEqual(result.kpis["positions"], 0)
        self.assertTrue(result.activity_segments.empty)

    def test_fleet_charts_follow_search_and_class(self) -> None:
        all_classes = self._movement()
        self.assertEqual(len(all_classes.fleet_speeds), 3)
        self.assertEqual(len(all_classes.fleet_speed_pairs), 2)
        self.assertEqual(len(all_classes.fleet_activity), 2)

        class_a = self._movement(transponder_class="A")
        self.assertEqual(len(class_a.fleet_speeds), 2)
        self.assertEqual(len(class_a.fleet_speed_pairs), 1)
        self.assertEqual(len(class_a.fleet_activity), 2)

        class_b = self._movement(transponder_class="B")
        self.assertEqual(len(class_b.fleet_speeds), 1)
        self.assertEqual(len(class_b.fleet_speed_pairs), 1)
        self.assertEqual(len(class_b.fleet_activity), 1)

        unknown = self._movement(transponder_class="Unknown")
        self.assertTrue(unknown.fleet_speeds.empty)
        self.assertTrue(unknown.fleet_speed_pairs.empty)
        self.assertTrue(unknown.fleet_activity.empty)

    def test_fleet_charts_follow_vessel_search(self) -> None:
        result = self._movement(search="ALPHA")
        self.assertEqual(len(result.fleet_speeds), 2)
        self.assertEqual(len(result.fleet_speed_pairs), 1)
        self.assertEqual(len(result.fleet_activity), 2)

    def test_fleet_activity_totals(self) -> None:
        result = self._movement()
        totals = dict(
            zip(
                result.fleet_activity["activity_state"],
                result.fleet_activity["duration_minutes"],
            )
        )
        self.assertAlmostEqual(float(totals["MOVING"]), 30.0)
        self.assertAlmostEqual(float(totals["STATIONARY"]), 30.0)


if __name__ == "__main__":
    unittest.main()
