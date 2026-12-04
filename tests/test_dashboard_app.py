"""Offline app tests for the Streamlit dashboard entry point."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from datetime import date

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
        self.assertEqual(metrics["Port calls"], "2")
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


if __name__ == "__main__":
    unittest.main()
