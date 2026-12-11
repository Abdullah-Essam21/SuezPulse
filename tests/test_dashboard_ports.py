"""Offline tests for the Ports and calls data loaders."""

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


class DashboardPortsTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dashboard_ports_")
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
        data.load_port_filter_options.clear()
        data.load_port_calls.clear()
        data.load_port_directory.clear()

    def _calls(
        self,
        start: date = date(2024, 1, 1),
        end: date = date(2024, 1, 2),
        search: str = "",
        country: str = "All",
        port_key: int = 0,
        confidence_level: str = "All",
    ) -> data.PortCallData:
        result = data.load_port_calls(
            start, end, search, country, port_key, confidence_level
        )
        self.assertIsInstance(result, data.PortCallData)
        return result

    def test_filter_options(self) -> None:
        options = data.load_port_filter_options()
        self.assertIsInstance(options, data.PortFilterOptions)
        self.assertEqual(options.countries, ["ID", "MY", "SG", "US"])
        self.assertEqual(
            [port["port_key"] for port in options.ports],
            [20, 10],
        )
        self.assertEqual(
            [port["label"] for port in options.ports],
            ["Port Klang Test (MYPKG)", "Singapore Test (SGTST)"],
        )
        self.assertEqual(options.confidence_levels, ["HIGH", "LOW", "MEDIUM"])

    def test_kpis_for_all_calls(self) -> None:
        result = self._calls()
        self.assertEqual(result.kpis["port_calls"], 3)
        self.assertEqual(result.kpis["unique_vessels"], 2)
        self.assertEqual(result.kpis["unique_ports"], 2)
        self.assertAlmostEqual(result.kpis["median_dwell_minutes"], 75.0)
        self.assertEqual(result.kpis["open_calls"], 1)
        self.assertEqual(result.kpis["destination_matches"], 1)

    def test_date_range_is_half_open(self) -> None:
        first_day = self._calls(start=date(2024, 1, 1), end=date(2024, 1, 1))
        self.assertEqual(first_day.kpis["port_calls"], 1)
        self.assertEqual(first_day.kpis["open_calls"], 0)
        self.assertAlmostEqual(first_day.kpis["median_dwell_minutes"], 120.0)

        second_day = self._calls(start=date(2024, 1, 2), end=date(2024, 1, 2))
        self.assertEqual(second_day.kpis["port_calls"], 2)
        self.assertEqual(second_day.kpis["open_calls"], 1)
        self.assertAlmostEqual(second_day.kpis["median_dwell_minutes"], 30.0)

    def test_country_filter(self) -> None:
        result = self._calls(country="SG")
        self.assertEqual(result.kpis["port_calls"], 2)
        self.assertEqual(result.kpis["unique_vessels"], 1)
        self.assertEqual(result.kpis["unique_ports"], 1)
        self.assertEqual(result.kpis["open_calls"], 1)
        self.assertEqual(result.kpis["destination_matches"], 1)
        self.assertAlmostEqual(result.kpis["median_dwell_minutes"], 120.0)

        no_calls = self._calls(country="US")
        self.assertEqual(no_calls.kpis["port_calls"], 0)
        self.assertTrue(no_calls.ports_map.empty)
        self.assertTrue(no_calls.top_ports_by_calls.empty)
        self.assertTrue(no_calls.top_ports_by_dwell.empty)
        self.assertTrue(no_calls.calls.empty)
        self.assertTrue(no_calls.repeat_visits.empty)

    def test_port_filter(self) -> None:
        result = self._calls(port_key=20)
        self.assertEqual(result.kpis["port_calls"], 1)
        self.assertEqual(result.kpis["unique_vessels"], 1)
        self.assertEqual(result.kpis["open_calls"], 0)
        self.assertAlmostEqual(result.kpis["median_dwell_minutes"], 30.0)
        self.assertEqual(len(result.calls), 1)
        self.assertEqual(result.calls.loc[0, "vessel_name"], "BETA")

    def test_confidence_filter(self) -> None:
        high = self._calls(confidence_level="HIGH")
        self.assertEqual(high.kpis["port_calls"], 1)
        self.assertEqual(high.kpis["open_calls"], 0)

        low = self._calls(confidence_level="LOW")
        self.assertEqual(low.kpis["port_calls"], 1)
        self.assertEqual(low.kpis["open_calls"], 1)
        self.assertTrue(pd.isna(low.kpis["median_dwell_minutes"]))

        unknown = self._calls(confidence_level="Unknown")
        self.assertEqual(unknown.kpis["port_calls"], 0)
        self.assertTrue(unknown.calls.empty)

    def test_vessel_search_applies_to_calls(self) -> None:
        result = self._calls(search="BETA")
        self.assertEqual(result.kpis["port_calls"], 1)
        self.assertEqual(result.kpis["unique_vessels"], 1)
        self.assertEqual(result.calls.loc[0, "mmsi"], BETA)

        no_match = self._calls(search="ZZZ")
        self.assertEqual(no_match.kpis["port_calls"], 0)
        self.assertTrue(no_match.ports_map.empty)
        self.assertTrue(no_match.calls_per_hour.empty)
        self.assertTrue(no_match.calls_per_day.empty)
        self.assertTrue(no_match.confidence_counts.empty)
        self.assertTrue(no_match.match_counts.empty)

    def test_chart_frames(self) -> None:
        result = self._calls()

        self.assertEqual(len(result.ports_map), 2)
        self.assertEqual(
            list(result.ports_map["port_code"]),
            ["SGTST", "MYPKG"],
        )
        self.assertEqual(list(result.ports_map["calls"]), [2, 1])

        self.assertEqual(
            list(result.top_ports_by_calls["port_code"]),
            ["SGTST", "MYPKG"],
        )
        self.assertEqual(
            list(result.top_ports_by_dwell["port_code"]),
            ["SGTST", "MYPKG"],
        )
        self.assertEqual(
            list(result.top_ports_by_dwell["median_dwell_minutes"]),
            [120.0, 30.0],
        )

        self.assertEqual(len(result.calls_per_hour), 2)
        self.assertEqual(
            [int(value) for value in result.calls_per_hour["hour"]],
            [1, 12],
        )
        self.assertEqual(
            [int(value) for value in result.calls_per_hour["port_calls"]],
            [1, 2],
        )
        self.assertEqual(len(result.calls_per_day), 2)
        self.assertEqual(
            [int(value) for value in result.calls_per_day["port_calls"]],
            [1, 2],
        )

        confidence = dict(
            zip(
                result.confidence_counts["confidence_level"],
                result.confidence_counts["calls"],
            )
        )
        self.assertEqual(confidence, {"HIGH": 1, "LOW": 1, "MEDIUM": 1})

        matches = dict(
            zip(
                result.match_counts["destination_match_status"],
                result.match_counts["calls"],
            )
        )
        self.assertEqual(
            matches,
            {"MATCHED": 1, "MISSING": 1, "UNMATCHED": 1},
        )

    def test_calls_table_hides_surrogate_key_and_orders_latest_first(self) -> None:
        result = self._calls()
        self.assertEqual(len(result.calls), 3)
        self.assertNotIn("port_call_key", result.calls.columns)
        arrivals = list(result.calls["arrival_timestamp"])
        self.assertEqual(arrivals, sorted(arrivals, reverse=True))
        self.assertEqual(
            list(result.calls["vessel_name"]),
            ["ALPHA", "BETA", "ALPHA"],
        )
        self.assertTrue(bool(result.calls.loc[0, "is_open"]))
        self.assertTrue(pd.isna(result.calls.loc[0, "departure_timestamp"]))

    def test_repeat_visits_and_turnaround(self) -> None:
        result = self._calls()
        self.assertEqual(len(result.repeat_visits), 1)
        row = result.repeat_visits.iloc[0]
        self.assertEqual(row["mmsi"], ALPHA)
        self.assertEqual(row["port_code"], "SGTST")
        self.assertEqual(int(row["call_count"]), 2)
        self.assertAlmostEqual(
            float(row["median_days_between_arrivals"]), 1.0
        )
        self.assertAlmostEqual(float(row["median_hours_between_calls"]), 22.0)

    def test_repeat_visits_empty_without_two_calls(self) -> None:
        result = self._calls(start=date(2024, 1, 1), end=date(2024, 1, 1))
        self.assertEqual(result.kpis["port_calls"], 1)
        self.assertTrue(result.repeat_visits.empty)

    def test_port_directory_ignores_filters_and_searches(self) -> None:
        directory = data.load_port_directory("")
        self.assertIsInstance(directory, pd.DataFrame)
        self.assertEqual(len(directory), 4)
        self.assertEqual(
            list(directory.columns),
            [
                "port_code",
                "port_name",
                "country_code",
                "latitude",
                "longitude",
            ],
        )

        self.assertEqual(len(data.load_port_directory("singapore")), 1)
        self.assertEqual(len(data.load_port_directory("SGTST")), 1)
        self.assertEqual(len(data.load_port_directory("Test")), 4)
        self.assertTrue(data.load_port_directory("ZZZ").empty)


if __name__ == "__main__":
    unittest.main()
