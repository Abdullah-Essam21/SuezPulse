"""Offline app tests for the Streamlit dashboard entry point."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from datetime import date

import duckdb

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from streamlit.testing.v1 import AppTest  # noqa: E402

import dashboard.data as data  # noqa: E402
from dashboard_fixture import create_serving_fixture  # noqa: E402

APP_PATH = os.path.join(PROJECT_ROOT, "dashboard", "app.py")


class DashboardAppTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="dashboard_app_")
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
        data.load_voyages.clear()
        data.load_aton.clear()
        data.load_daily_trends.clear()
        data.load_coverage.clear()

    def _run_app(self) -> AppTest:
        app = AppTest.from_file(APP_PATH, default_timeout=30)
        app.run()
        self.assertEqual(len(app.exception), 0)
        return app

    def test_overview_renders_and_date_filter_changes_kpis(self) -> None:
        app = self._run_app()
        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Positions"], "3")
        self.assertEqual(metrics["Active vessels"], "2")
        self.assertEqual(metrics["Port calls"], "3")
        self.assertEqual(metrics["Active days"], "2")
        self.assertEqual(len(app.subheader), 6)

        app.date_input[0].set_value(date(2024, 1, 1))
        app.date_input[1].set_value(date(2024, 1, 1))
        app.run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Positions"], "2")
        self.assertEqual(metrics["Active vessels"], "1")
        self.assertEqual(metrics["Port calls"], "1")
        self.assertEqual(metrics["Active days"], "1")

    def test_missing_database_shows_friendly_error(self) -> None:
        os.environ["DASHBOARD_DB_PATH"] = os.path.join(self.tmp, "missing.duckdb")
        self._clear_caches()
        app = self._run_app()
        self.assertEqual(
            [error.value for error in app.error],
            [
                "Serving database not found. Start the pipeline or check "
                "DASHBOARD_DB_PATH."
            ],
        )
        self.assertEqual([button.label for button in app.button], ["Refresh data"])

    def _open_movement(self) -> AppTest:
        app = self._run_app()
        app.radio[0].set_value("Vessel movement").run()
        self.assertEqual(len(app.exception), 0)
        return app

    def test_movement_page_renders_selected_vessel(self) -> None:
        app = self._open_movement()
        self.assertEqual(app.selectbox[0].value, "111111111")

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Positions"], "2")
        self.assertEqual(metrics["Observed distance"], "3.0 nm")
        self.assertEqual(metrics["Average reported speed"], "5.5 kn")
        self.assertEqual(metrics["Maximum reported speed"], "6.0 kn")
        self.assertEqual(metrics["Signal gaps"], "0")
        self.assertEqual(metrics["Invalid movements"], "0")

        labels = [subheader.value for subheader in app.subheader]
        for label in (
            "Track",
            "Speed over time",
            "Activity timeline",
            "Fleet speed distribution",
            "Calculated versus reported speed",
            "Fleet activity time by state",
            "Selected vessel positions",
            "Movement quality",
        ):
            self.assertIn(label, labels)

    def test_movement_single_position_vessel_is_not_empty(self) -> None:
        app = self._open_movement()
        app.selectbox[0].set_value("222222222").run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Positions"], "1")
        self.assertEqual(metrics["Signal gaps"], "1")
        self.assertEqual(metrics["Invalid movements"], "1")

        infos = [info.value for info in app.info]
        self.assertNotIn(
            "No position data for the selected vessel in the selected period.",
            infos,
        )

    def test_movement_vessel_without_positions_shows_empty_states(self) -> None:
        app = self._open_movement()
        app.selectbox[0].set_value("333333333").run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Positions"], "0")
        self.assertEqual(metrics["Average reported speed"], "No data")

        infos = [info.value for info in app.info]
        self.assertIn(
            "No position data for the selected vessel in the selected period.",
            infos,
        )
        self.assertIn(
            "No reported speed data for the selected vessel in the "
            "selected period.",
            infos,
        )
        self.assertIn(
            "No activity segments for the selected vessel in the selected "
            "period.",
            infos,
        )

    def test_movement_no_search_match_shows_empty_state(self) -> None:
        app = self._open_movement()
        app.text_input[0].set_value("ZZZ").run()
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(
            [info.value for info in app.info],
            ["No vessels match the current search."],
        )
        self.assertEqual(len(app.selectbox), 0)

    def _open_ports(self) -> AppTest:
        app = self._run_app()
        app.radio[0].set_value("Ports and calls").run()
        self.assertEqual(len(app.exception), 0)
        return app

    def test_ports_page_renders_kpis_and_sections(self) -> None:
        app = self._open_ports()

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Port calls"], "3")
        self.assertEqual(metrics["Unique vessels with calls"], "2")
        self.assertEqual(metrics["Unique ports with calls"], "2")
        self.assertEqual(metrics["Median dwell"], "75.0 min")
        self.assertEqual(metrics["Open calls"], "1")
        self.assertEqual(metrics["Calls with destination match"], "1")

        labels = [subheader.value for subheader in app.subheader]
        for label in (
            "Ports by call count",
            "Top ports by calls",
            "Top ports by median dwell",
            "Calls per day",
            "Confidence level distribution",
            "Destination match status",
            "Port calls",
            "Repeat visits and turnaround",
            "Port directory",
        ):
            self.assertIn(label, labels)

        self.assertEqual(app.selectbox[0].value, "All")
        self.assertEqual(app.selectbox[1].value, 0)
        self.assertEqual(app.selectbox[2].value, "All")

    def test_ports_country_and_confidence_filters(self) -> None:
        app = self._open_ports()

        app.selectbox[0].set_value("SG").run()
        self.assertEqual(len(app.exception), 0)
        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Port calls"], "2")
        self.assertEqual(metrics["Unique vessels with calls"], "1")
        self.assertEqual(metrics["Open calls"], "1")

        app.selectbox[2].set_value("LOW").run()
        self.assertEqual(len(app.exception), 0)
        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Port calls"], "1")
        self.assertEqual(metrics["Open calls"], "1")
        self.assertEqual(metrics["Median dwell"], "No data")

    def test_ports_port_filter_narrows_calls(self) -> None:
        app = self._open_ports()
        app.selectbox[1].set_value(20).run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Port calls"], "1")
        self.assertEqual(metrics["Unique ports with calls"], "1")
        self.assertEqual(metrics["Median dwell"], "30.0 min")

    def test_ports_country_without_calls_shows_empty_states(self) -> None:
        app = self._open_ports()
        app.selectbox[0].set_value("US").run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Port calls"], "0")
        self.assertEqual(metrics["Median dwell"], "No data")

        infos = [info.value for info in app.info]
        self.assertIn("No port calls in the selected period.", infos)
        self.assertIn("No closed port calls in the selected period.", infos)
        self.assertIn("No repeat visits in the selected period.", infos)

        # The directory still renders even when no calls match.
        self.assertEqual(len(app.dataframe), 1)
        self.assertEqual(len(app.dataframe[0].value), 4)

    def test_ports_directory_search(self) -> None:
        app = self._open_ports()
        self.assertEqual(len(app.dataframe), 3)

        next(
            field for field in app.text_input if field.label == "Search ports"
        ).set_value("Singapore").run()
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.dataframe), 3)
        self.assertEqual(len(app.dataframe[2].value), 1)

        next(
            field for field in app.text_input if field.label == "Search ports"
        ).set_value("ZZZ").run()
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(len(app.dataframe), 2)
        self.assertIn("No ports match the search.", [info.value for info in app.info])

    def _open_voyages(self) -> AppTest:
        app = self._run_app()
        app.radio[0].set_value("Voyages and fleet").run()
        self.assertEqual(len(app.exception), 0)
        return app

    def test_voyages_page_renders_kpis_and_sections(self) -> None:
        app = self._open_voyages()
        self.assertEqual(app.selectbox[0].value, "111111111")

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Voyage updates"], "4")
        self.assertEqual(metrics["Unique vessels with updates"], "1")
        self.assertEqual(metrics["Updates with a destination"], "3")
        self.assertEqual(metrics["Updates with a resolved ETA"], "3")
        self.assertEqual(metrics["Updates with a draught"], "4")
        self.assertEqual(metrics["Vessels with a dimension row"], "3")

        labels = [subheader.value for subheader in app.subheader]
        for label in (
            "Top destinations",
            "Resolved ETA",
            "Draught distribution",
            "Voyage timeline",
            "Vessel count by type",
            "Vessel length distribution",
            "Voyage updates",
            "Vessel directory",
            "Aids to navigation",
        ):
            self.assertIn(label, labels)

        self.assertEqual(len(app.dataframe), 3)
        self.assertNotIn("No AtoN data in this run.", [info.value for info in app.info])

    def test_voyages_destination_filter(self) -> None:
        app = self._open_voyages()
        next(
            field
            for field in app.text_input
            if field.label == "Destination contains"
        ).set_value("SINGAPORE").run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Voyage updates"], "2")
        self.assertEqual(metrics["Updates with a destination"], "2")
        self.assertEqual(metrics["Updates with a resolved ETA"], "2")
        self.assertEqual(metrics["Updates with a draught"], "2")
        self.assertEqual(metrics["Vessels with a dimension row"], "3")

        self.assertEqual(len(app.dataframe), 3)
        self.assertEqual(len(app.dataframe[0].value), 2)
        self.assertEqual(len(app.dataframe[1].value), 2)
        self.assertEqual(len(app.dataframe[2].value), 3)

    def test_voyages_no_destination_match_keeps_fleet_and_directory(self) -> None:
        app = self._open_voyages()
        next(
            field
            for field in app.text_input
            if field.label == "Destination contains"
        ).set_value("ZZZ").run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Voyage updates"], "0")
        self.assertEqual(metrics["Updates with a destination"], "0")
        self.assertEqual(metrics["Updates with a resolved ETA"], "0")
        self.assertEqual(metrics["Updates with a draught"], "0")
        self.assertEqual(metrics["Vessels with a dimension row"], "3")

        infos = [info.value for info in app.info]
        self.assertEqual(
            infos.count("No voyage updates in the selected period."),
            5,
        )
        self.assertEqual(len(app.dataframe), 1)
        self.assertEqual(len(app.dataframe[0].value), 3)

    def test_voyages_vessel_selection_changes_voyage_data(self) -> None:
        app = self._open_voyages()
        app.selectbox[0].set_value("222222222").run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Voyage updates"], "1")
        self.assertEqual(metrics["Updates with a destination"], "1")
        self.assertEqual(metrics["Updates with a resolved ETA"], "1")
        self.assertEqual(metrics["Updates with a draught"], "1")
        self.assertEqual(metrics["Vessels with a dimension row"], "3")

        self.assertEqual(len(app.dataframe[0].value), 1)
        self.assertEqual(len(app.dataframe[1].value), 1)
        self.assertEqual(len(app.dataframe[2].value), 3)

    def test_voyages_date_filter_changes_kpis(self) -> None:
        app = self._open_voyages()
        app.date_input[0].set_value(date(2024, 1, 1))
        app.date_input[1].set_value(date(2024, 1, 1)).run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Voyage updates"], "2")
        self.assertEqual(metrics["Updates with a destination"], "2")
        self.assertEqual(metrics["Updates with a resolved ETA"], "2")
        self.assertEqual(metrics["Updates with a draught"], "2")
        self.assertEqual(metrics["Vessels with a dimension row"], "3")

        app.date_input[0].set_value(date(2024, 1, 2))
        app.date_input[1].set_value(date(2024, 1, 2)).run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Voyage updates"], "2")
        self.assertEqual(metrics["Updates with a destination"], "1")
        self.assertEqual(metrics["Updates with a resolved ETA"], "1")
        self.assertEqual(metrics["Updates with a draught"], "2")

    def test_voyages_no_vessel_search_match_shows_empty_state(self) -> None:
        app = self._open_voyages()
        next(
            field for field in app.text_input if field.label == "Vessel search"
        ).set_value("ZZZ").run()
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(
            [info.value for info in app.info],
            ["No vessels match the current search."],
        )
        self.assertEqual(len(app.selectbox), 0)

    def test_voyages_aton_empty_state(self) -> None:
        con = duckdb.connect(self.db_path)
        con.execute("DELETE FROM dim_aid_to_navigation")
        con.close()
        self._clear_caches()

        app = self._open_voyages()
        self.assertIn(
            "No AtoN data in this run.", [info.value for info in app.info]
        )
        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Voyage updates"], "4")

    def _open_daily(self) -> AppTest:
        app = self._run_app()
        app.radio[0].set_value("Daily trends and coverage").run()
        self.assertEqual(len(app.exception), 0)
        return app

    def test_daily_page_renders_kpis_and_sections(self) -> None:
        app = self._open_daily()
        self.assertEqual(app.selectbox[0].value, "")

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Active vessel-days"], "5")
        self.assertEqual(metrics["Total distance (daily sum)"], "17.0 nm")
        self.assertEqual(metrics["Total activity minutes"], "100.0 min")
        self.assertEqual(metrics["Total signal gap minutes"], "6.0 min")
        self.assertEqual(metrics["Average reported speed"], "6.0 kn")
        self.assertEqual(metrics["Port calls"], "3")

        labels = [subheader.value for subheader in app.subheader]
        for label in (
            "Active vessels per day",
            "Distance per day",
            "Activity minutes per day by movement type",
            "Port calls per day",
            "Signal gap minutes per day",
            "Top 10 vessels by distance",
            "Coverage",
            "Transponder class comparison",
        ):
            self.assertIn(label, labels)

        self.assertEqual(len(app.dataframe), 2)
        self.assertEqual(len(app.dataframe[0].value), 27)
        self.assertEqual(len(app.dataframe[1].value), 2)

    def test_daily_vessel_selection_changes_kpis(self) -> None:
        app = self._open_daily()
        app.selectbox[0].set_value("111111111").run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Active vessel-days"], "2")
        self.assertEqual(metrics["Total distance (daily sum)"], "12.0 nm")
        self.assertEqual(metrics["Total activity minutes"], "80.0 min")
        self.assertEqual(metrics["Total signal gap minutes"], "5.0 min")
        self.assertEqual(metrics["Average reported speed"], "5.5 kn")
        self.assertEqual(metrics["Port calls"], "2")

    def test_daily_date_filter_changes_kpis(self) -> None:
        app = self._open_daily()
        app.date_input[0].set_value(date(2024, 1, 1))
        app.date_input[1].set_value(date(2024, 1, 1)).run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Active vessel-days"], "2")
        self.assertEqual(metrics["Total distance (daily sum)"], "12.0 nm")
        self.assertEqual(metrics["Total activity minutes"], "70.0 min")
        self.assertEqual(metrics["Total signal gap minutes"], "3.0 min")
        self.assertEqual(metrics["Average reported speed"], "5.5 kn")
        self.assertEqual(metrics["Port calls"], "1")

        app.date_input[0].set_value(date(2024, 1, 2))
        app.date_input[1].set_value(date(2024, 1, 2)).run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Active vessel-days"], "3")
        self.assertEqual(metrics["Total distance (daily sum)"], "5.0 nm")
        self.assertEqual(metrics["Total activity minutes"], "30.0 min")
        self.assertEqual(metrics["Total signal gap minutes"], "3.0 min")
        self.assertEqual(metrics["Average reported speed"], "7.0 kn")
        self.assertEqual(metrics["Port calls"], "2")

    def test_daily_no_search_match_keeps_coverage(self) -> None:
        app = self._open_daily()
        next(
            field for field in app.text_input if field.label == "Vessel search"
        ).set_value("ZZZ").run()
        self.assertEqual(len(app.exception), 0)

        metrics = {metric.label: metric.value for metric in app.metric}
        self.assertEqual(metrics["Active vessel-days"], "0")
        self.assertEqual(metrics["Total distance (daily sum)"], "0.0 nm")
        self.assertEqual(metrics["Average reported speed"], "No data")

        infos = [info.value for info in app.info]
        self.assertIn("No daily activity in the selected period.", infos)
        self.assertIn("No port calls in the selected period.", infos)
        self.assertIn("No vessel distance in the selected period.", infos)

        # Coverage and the transponder table still render.
        self.assertEqual(len(app.dataframe), 2)
        self.assertEqual(len(app.dataframe[0].value), 27)
        self.assertEqual(len(app.dataframe[1].value), 2)
        self.assertEqual(len(app.selectbox), 0)

    def test_daily_transponder_empty_state(self) -> None:
        con = duckdb.connect(self.db_path)
        con.execute("DELETE FROM fact_position_reports")
        con.close()
        self._clear_caches()

        app = self._open_daily()
        self.assertIn(
            "No position data for a class comparison.",
            [info.value for info in app.info],
        )
        self.assertEqual(len(app.dataframe), 1)
        self.assertEqual(len(app.dataframe[0].value), 27)


if __name__ == "__main__":
    unittest.main()
