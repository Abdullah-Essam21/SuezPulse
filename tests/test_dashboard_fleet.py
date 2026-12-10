"""Offline tests for the Overview fleet-composition loader."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import dashboard.data as data  # noqa: E402
from dashboard_fixture import create_serving_fixture  # noqa: E402


class DashboardFleetCompositionTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dashboard_fleet_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "serving.duckdb")
        self._old_path = os.environ.get("DASHBOARD_DB_PATH")
        os.environ["DASHBOARD_DB_PATH"] = self.db_path
        create_serving_fixture(self.db_path)
        data.load_fleet_composition.clear()

    def tearDown(self) -> None:
        data.load_fleet_composition.clear()
        if self._old_path is None:
            os.environ.pop("DASHBOARD_DB_PATH", None)
        else:
            os.environ["DASHBOARD_DB_PATH"] = self._old_path
        self._tmp.cleanup()

    def _composition(self, search: str = "") -> data.FleetCompositionData:
        result = data.load_fleet_composition(search)
        self.assertIsInstance(result, data.FleetCompositionData)
        return result

    def test_vessel_types_follow_search_only(self) -> None:
        counts = dict(
            zip(
                self._composition().vessel_types["type_label"],
                self._composition().vessel_types["vessels"],
            )
        )
        self.assertEqual(
            {key: int(value) for key, value in counts.items()},
            {"Cargo": 1, "Tanker": 1, "Unknown": 1},
        )

        alpha = self._composition("ALPHA")
        self.assertEqual(
            dict(
                zip(
                    alpha.vessel_types["type_label"],
                    alpha.vessel_types["vessels"],
                )
            ),
            {"Cargo": 1},
        )
        self.assertTrue(self._composition("ZZZ").vessel_types.empty)

    def test_vessel_lengths_follow_search_only(self) -> None:
        self.assertEqual(
            sorted(
                float(value)
                for value in self._composition().vessel_lengths["length_meters"]
            ),
            [180.0, 250.0],
        )

        alpha = self._composition("ALPHA")
        self.assertEqual(
            [
                float(value)
                for value in alpha.vessel_lengths["length_meters"]
            ],
            [180.0],
        )
        self.assertTrue(self._composition("ZZZ").vessel_lengths.empty)

    def test_vessel_type_label_mapping(self) -> None:
        cases = {
            30: "Fishing",
            31: "Towing",
            32: "Towing",
            33: "Dredging",
            34: "Diving",
            35: "Military",
            36: "Sailing",
            37: "Pleasure craft",
            40: "High speed craft",
            49: "High speed craft",
            50: "Pilot",
            51: "Search and rescue",
            52: "Tug",
            53: "Port tender",
            54: "Anti-pollution",
            55: "Law enforcement",
            58: "Medical",
            60: "Passenger",
            69: "Passenger",
            70: "Cargo",
            79: "Cargo",
            80: "Tanker",
            89: "Tanker",
            90: "Other",
            99: "Other",
            0: "0",
        }
        for code, label in cases.items():
            self.assertEqual(data.vessel_type_label(code), label)
        self.assertEqual(data.vessel_type_label(None), "Unknown")
        self.assertEqual(data.vessel_type_label(float("nan")), "Unknown")


if __name__ == "__main__":
    unittest.main()
