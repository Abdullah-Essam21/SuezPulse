"""Offline tests for the Voyages and fleet data loaders."""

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


class DashboardVoyagesTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dashboard_voyages_")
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
        data.load_voyages.clear()
        data.load_aton.clear()

    def _voyages(
        self,
        start: date = date(2024, 1, 1),
        end: date = date(2024, 1, 2),
        search: str = "",
        mmsi: str = ALPHA,
        destination: str = "",
    ) -> data.VoyageData:
        result = data.load_voyages(
            start, end, search, mmsi, destination
        )
        self.assertIsInstance(result, data.VoyageData)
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

    def test_kpis_for_selected_vessel(self) -> None:
        alpha = self._voyages()
        self.assertEqual(alpha.kpis["voyage_updates"], 4)
        self.assertEqual(alpha.kpis["unique_vessels"], 1)
        self.assertEqual(alpha.kpis["updates_with_destination"], 3)
        self.assertEqual(alpha.kpis["updates_with_eta"], 3)
        self.assertEqual(alpha.kpis["updates_with_draught"], 4)
        self.assertEqual(alpha.kpis["vessels_with_dimension"], 3)

        beta = self._voyages(mmsi=BETA)
        self.assertEqual(beta.kpis["voyage_updates"], 1)
        self.assertEqual(beta.kpis["unique_vessels"], 1)
        self.assertEqual(beta.kpis["updates_with_destination"], 1)
        self.assertEqual(beta.kpis["updates_with_eta"], 1)
        self.assertEqual(beta.kpis["updates_with_draught"], 1)
        self.assertEqual(beta.kpis["vessels_with_dimension"], 3)

        gamma = self._voyages(mmsi=GAMMA)
        self.assertEqual(gamma.kpis["voyage_updates"], 0)
        self.assertEqual(gamma.kpis["unique_vessels"], 0)
        self.assertEqual(gamma.kpis["updates_with_destination"], 0)
        self.assertEqual(gamma.kpis["updates_with_eta"], 0)
        self.assertEqual(gamma.kpis["updates_with_draught"], 0)
        self.assertEqual(gamma.kpis["vessels_with_dimension"], 3)

    def test_date_range_is_half_open(self) -> None:
        first_day = self._voyages(
            start=date(2024, 1, 1), end=date(2024, 1, 1)
        )
        self.assertEqual(first_day.kpis["voyage_updates"], 2)
        self.assertEqual(first_day.kpis["updates_with_destination"], 2)
        self.assertEqual(first_day.kpis["updates_with_eta"], 2)
        self.assertEqual(first_day.kpis["updates_with_draught"], 2)
        self.assertEqual(len(first_day.updates), 2)

        second_day = self._voyages(
            start=date(2024, 1, 2), end=date(2024, 1, 2)
        )
        self.assertEqual(second_day.kpis["voyage_updates"], 2)
        self.assertEqual(second_day.kpis["updates_with_destination"], 1)
        self.assertEqual(second_day.kpis["updates_with_eta"], 1)
        self.assertEqual(second_day.kpis["updates_with_draught"], 2)
        self.assertEqual(len(second_day.updates), 2)

    def test_destination_filter(self) -> None:
        singapore = self._voyages(destination="SINGAPORE")
        self.assertEqual(singapore.kpis["voyage_updates"], 2)
        self.assertEqual(singapore.kpis["updates_with_destination"], 2)
        self.assertEqual(singapore.kpis["updates_with_eta"], 2)
        self.assertEqual(singapore.kpis["updates_with_draught"], 2)
        self.assertEqual(len(singapore.destinations), 1)
        self.assertEqual(singapore.destinations.loc[0, "destination"], "SINGAPORE")
        self.assertEqual(int(singapore.destinations.loc[0, "updates"]), 2)

        port = self._voyages(destination="PORT")
        self.assertEqual(port.kpis["voyage_updates"], 1)
        self.assertEqual(port.updates.loc[0, "destination"], "PORT KLANG")

        none = self._voyages(destination="ZZZ")
        self.assertEqual(none.kpis["voyage_updates"], 0)
        self.assertEqual(none.kpis["vessels_with_dimension"], 3)
        self.assertTrue(none.destinations.empty)
        self.assertTrue(none.eta_per_day.empty)
        self.assertTrue(none.draughts.empty)
        self.assertTrue(none.updates.empty)

    def test_destinations_exclude_null_and_keep_raw_text(self) -> None:
        result = self._voyages()
        self.assertEqual(len(result.destinations), 2)
        self.assertEqual(
            list(result.destinations["destination"]),
            ["SINGAPORE", "PORT KLANG"],
        )
        self.assertEqual(
            [int(value) for value in result.destinations["updates"]],
            [2, 1],
        )

    def test_eta_window_uses_latest_reported_at(self) -> None:
        result = self._voyages()
        self.assertEqual(len(result.eta_per_day), 2)
        self.assertEqual(
            list(result.eta_per_day["date"]),
            [pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03")],
        )
        self.assertEqual(
            [int(value) for value in result.eta_per_day["resolved_etas"]],
            [1, 1],
        )

        beta = self._voyages(mmsi=BETA)
        self.assertEqual(len(beta.eta_per_day), 1)
        self.assertEqual(
            beta.eta_per_day.loc[0, "date"], pd.Timestamp("2024-01-04")
        )
        self.assertEqual(int(beta.eta_per_day.loc[0, "resolved_etas"]), 1)

    def test_draughts_include_only_non_null_values(self) -> None:
        result = self._voyages()
        values = sorted(float(value) for value in result.draughts["draught_meters"])
        self.assertEqual(values, [8.5, 9.0, 9.5, 10.0])

        gamma = self._voyages(mmsi=GAMMA)
        self.assertTrue(gamma.draughts.empty)

    def test_vessel_types_follow_search_only(self) -> None:
        all_types = self._voyages(
            start=date(2024, 1, 1),
            end=date(2024, 1, 1),
            mmsi=BETA,
            destination="ZZZ",
        )
        counts = dict(
            zip(all_types.vessel_types["type_label"], all_types.vessel_types["vessels"])
        )
        self.assertEqual(
            {key: int(value) for key, value in counts.items()},
            {"Cargo": 1, "Tanker": 1, "Unknown": 1},
        )

        alpha_types = self._voyages(search="ALPHA")
        self.assertEqual(
            dict(
                zip(
                    alpha_types.vessel_types["type_label"],
                    alpha_types.vessel_types["vessels"],
                )
            ),
            {"Cargo": 1},
        )
        self.assertTrue(self._voyages(search="ZZZ").vessel_types.empty)

    def test_vessel_lengths_follow_search_only(self) -> None:
        all_lengths = self._voyages(
            start=date(2024, 1, 1),
            end=date(2024, 1, 1),
            mmsi=BETA,
            destination="ZZZ",
        )
        self.assertEqual(
            sorted(float(value) for value in all_lengths.vessel_lengths["length_meters"]),
            [180.0, 250.0],
        )

        alpha_lengths = self._voyages(search="ALPHA")
        self.assertEqual(
            [float(value) for value in alpha_lengths.vessel_lengths["length_meters"]],
            [180.0],
        )
        self.assertTrue(self._voyages(search="ZZZ").vessel_lengths.empty)

    def test_vessels_with_dimension_follows_search_only(self) -> None:
        self.assertEqual(
            self._voyages(
                start=date(2024, 1, 1),
                end=date(2024, 1, 1),
                mmsi=BETA,
                destination="ZZZ",
            ).kpis["vessels_with_dimension"],
            3,
        )
        self.assertEqual(
            self._voyages(search="ALPHA").kpis["vessels_with_dimension"], 1
        )
        self.assertEqual(
            self._voyages(search="ZZZ").kpis["vessels_with_dimension"], 0
        )

    def test_vessel_directory_follows_search_only(self) -> None:
        directory = self._voyages(
            start=date(2024, 1, 1),
            end=date(2024, 1, 1),
            mmsi=BETA,
            destination="ZZZ",
        ).vessels
        self.assertEqual(len(directory), 3)
        self.assertEqual(list(directory["mmsi"]), [ALPHA, BETA, GAMMA])

        alpha = directory[directory["mmsi"] == ALPHA].iloc[0]
        self.assertEqual(alpha["vessel_name"], "ALPHA")
        self.assertEqual(alpha["call_sign"], "ALPHA1")
        self.assertEqual(int(alpha["imo"]), 9000001)
        self.assertEqual(alpha["type_label"], "Cargo")
        self.assertAlmostEqual(float(alpha["length_meters"]), 180.0)
        self.assertAlmostEqual(float(alpha["width_meters"]), 28.0)
        self.assertEqual(alpha["destination"], "SINGAPORE")
        self.assertAlmostEqual(float(alpha["draught_meters"]), 10.0)

        gamma = directory[directory["mmsi"] == GAMMA].iloc[0]
        self.assertEqual(gamma["type_label"], "Unknown")
        self.assertTrue(pd.isna(gamma["length_meters"]))
        self.assertTrue(pd.isna(gamma["destination"]))

        self.assertEqual(len(self._voyages(search="ALPHA").vessels), 1)
        self.assertTrue(self._voyages(search="ZZZ").vessels.empty)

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

    def test_aton_loads_locations_and_type_counts(self) -> None:
        result = data.load_aton()
        self.assertIsInstance(result, data.AtonData)
        self.assertEqual(len(result.locations), 3)
        self.assertEqual(
            list(result.locations.columns),
            ["mmsi", "name", "aton_type_code", "latitude", "longitude"],
        )
        counts = dict(
            zip(result.type_counts["aton_type"], result.type_counts["count"])
        )
        self.assertEqual(
            {key: int(value) for key, value in counts.items()},
            {"1": 2, "2": 1},
        )

    def test_aton_empty_table(self) -> None:
        con = duckdb.connect(self.db_path)
        con.execute("DELETE FROM dim_aid_to_navigation")
        con.close()
        data.load_aton.clear()

        result = data.load_aton()
        self.assertIsInstance(result, data.AtonData)
        self.assertTrue(result.locations.empty)
        self.assertTrue(result.type_counts.empty)


if __name__ == "__main__":
    unittest.main()
