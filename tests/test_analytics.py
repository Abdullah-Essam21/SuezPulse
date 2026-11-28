"""Offline tests for the Phase 10 analytical validation.

The fixture builds a tiny but complete Gold warehouse with the real transform,
then adds the rows needed to exercise each analytical question.  The live
warehouse under ``data/`` is never touched.  Run with::

    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from datetime import date, datetime

import duckdb

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import analytics  # noqa: E402
import transform  # noqa: E402

MMSI_A = 111000111
MMSI_B = 222000222

PORT_A = "SGTST"
PORT_B = "SGTS2"

DATE_START = date(2024, 1, 1)
DATE_END = date(2024, 1, 3)


class AnalyticalValidationTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_analytics_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "analytics.duckdb")
        self.con = duckdb.connect(self.db_path)
        self._create_bronze()
        self._create_silver_ports()
        self._insert_port(PORT_A, "Port A", 1.0, 103.0)
        self._insert_port(PORT_B, "Port B", 2.0, 103.0)
        self._seed_positions()
        result = transform.run_transform(
            self.con,
            date_dim_start=DATE_START,
            date_dim_end=DATE_END,
        )
        self.assertEqual(result["status"], "ok")
        self._seed_analytics_extras()

    def tearDown(self) -> None:
        if self.con is not None:
            self.con.close()
        self._tmp.cleanup()

    # -- fixture ----------------------------------------------------------- #

    def _create_bronze(self) -> None:
        self.con.execute(
            """
            CREATE TABLE raw_ais_stream (
                received_at TIMESTAMP,
                message_type VARCHAR,
                raw_json JSON
            )
            """
        )
        self.con.execute(
            """
            CREATE TABLE dead_letter_queue (
                received_at TIMESTAMP,
                error VARCHAR,
                raw_payload VARCHAR
            )
            """
        )

    def _create_silver_ports(self) -> None:
        self.con.execute(
            """
            CREATE TABLE silver_ports (
                port_code      VARCHAR PRIMARY KEY,
                port_name      VARCHAR,
                country_code   VARCHAR,
                zone_code      VARCHAR,
                latitude       DOUBLE NOT NULL,
                longitude      DOUBLE NOT NULL,
                source         VARCHAR NOT NULL,
                source_version VARCHAR,
                source_file    VARCHAR,
                loaded_at      TIMESTAMP
            )
            """
        )

    def _insert_port(
        self, code: str, name: str, latitude: float, longitude: float
    ) -> None:
        self.con.execute(
            """
            INSERT INTO silver_ports
                (port_code, port_name, country_code, zone_code,
                 latitude, longitude, source, source_version, source_file,
                 loaded_at)
            VALUES (?, ?, 'SG', NULL, ?, ?, 'upply', 'v1', 'test.csv',
                    '2026-01-01 00:00:00')
            """,
            [code, name, latitude, longitude],
        )

    def _insert_position(
        self,
        mmsi: int,
        ts_utc: datetime,
        latitude: float,
        longitude: float,
        speed_over_ground: float,
    ) -> None:
        payload = {
            "MessageType": "PositionReport",
            "MetaData": {
                "MMSI": mmsi,
                "MMSI_String": str(mmsi),
                "ShipName": f"VESSEL {mmsi}",
                "latitude": latitude,
                "longitude": longitude,
                "time_utc": ts_utc.strftime(
                    "%Y-%m-%d %H:%M:%S.000000000 +0000 UTC"
                ),
            },
            "Message": {
                "PositionReport": {
                    "UserID": mmsi,
                    "MessageID": 1,
                    "Latitude": latitude,
                    "Longitude": longitude,
                    "Sog": speed_over_ground,
                    "Cog": 90.0,
                    "TrueHeading": 90,
                    "NavigationalStatus": 0,
                    "RateOfTurn": 0,
                    "PositionAccuracy": True,
                    "Raim": False,
                }
            },
        }
        self.con.execute(
            "INSERT INTO raw_ais_stream (received_at, message_type, raw_json) "
            "VALUES (?, 'PositionReport', ?::JSON)",
            [ts_utc, json.dumps(payload)],
        )

    def _seed_positions(self) -> None:
        # A: a complete port call, arrival strictly before departure.
        self._insert_position(
            MMSI_A, datetime(2024, 1, 1, 10, 0), 1.0, 103.0, 0.0
        )
        self._insert_position(
            MMSI_A, datetime(2024, 1, 1, 10, 10), 1.0, 103.0, 0.0
        )
        self._insert_position(
            MMSI_A, datetime(2024, 1, 1, 10, 20), 1.0, 103.0, 0.0
        )
        # B: ordinary movement away from every port.
        self._insert_position(
            MMSI_B, datetime(2024, 1, 1, 11, 0), 5.0, 104.0, 10.0
        )
        self._insert_position(
            MMSI_B, datetime(2024, 1, 1, 11, 10), 5.1, 104.0, 10.0
        )
        self._insert_position(
            MMSI_B, datetime(2024, 1, 1, 11, 20), 5.2, 104.0, 10.0
        )

    def _seed_analytics_extras(self) -> None:
        # A maritime area so the spatial traffic questions have something to
        # group by; the geometry itself lives only in Silver.
        self.con.execute(
            """
            INSERT INTO dim_maritime_area
                (maritime_area_key, source_area_id, area_name, country_code,
                 territory_name, sovereign_name, sovereign_iso3, pol_type,
                 area_km2, centroid_lat, centroid_lon, source,
                 source_version, source_loaded_at, effective_from,
                 effective_to, is_current)
            VALUES
                (1, 'MRGID_TEST', 'Test Area', 'SGP', 'Test', 'Test', 'SGP',
                 'Union EEZ and country', 1000, 1.0, 103.0, 'test', 'v1',
                 '2026-01-01 00:00:00', '2026-01-01 00:00:00', NULL, TRUE)
            """
        )
        self.con.execute(
            "UPDATE fact_position_reports SET maritime_area_key = 1"
        )

        # Latest reported destinations and one voyage history row.
        self.con.execute(
            "UPDATE dim_vessel SET destination = 'PORT A' WHERE mmsi = ?",
            [str(MMSI_A)],
        )
        self.con.execute(
            "UPDATE dim_vessel SET destination = 'NOWHERE' WHERE mmsi = ?",
            [str(MMSI_B)],
        )
        self.con.execute(
            """
            INSERT INTO fact_voyage_updates
                (voyage_id, mmsi, reported_at, destination, eta_month,
                 eta_day, eta_hour, eta_minute, eta_resolved_at,
                 draught_meters, imo, received_at)
            VALUES
                (1, ?, '2024-01-01 10:00:00', 'PORT A', 1, 1, 12, 0,
                 '2024-01-01 12:00:00', 8.5, NULL, '2024-01-01 10:00:00')
            """,
            [str(MMSI_A)],
        )

        # The first call is matched to the reported destination, and a second
        # call at the same port creates a repeat visit and an interval.
        self.con.execute(
            "UPDATE fact_port_calls SET destination_match_status = 'MATCHED'"
        )
        port_key = self.con.execute(
            "SELECT port_key FROM dim_port WHERE port_code = ?", [PORT_A]
        ).fetchone()[0]
        self.con.execute(
            """
            INSERT INTO fact_port_calls
                (port_call_key, mmsi, port_key, arrival_timestamp,
                 departure_timestamp, duration_minutes, arrival_latitude,
                 arrival_longitude, departure_latitude, departure_longitude,
                 minimum_distance_to_port_nm, positions_inside_port,
                 average_speed_knots, maximum_speed_knots, detection_method,
                 confidence_level, is_open, destination_match_status,
                 created_at)
            VALUES
                (2, ?, ?, '2024-01-01 11:00:00', '2024-01-01 11:10:00',
                 10.0, 1.0, 103.0, 1.0, 103.0, 0.0, 2, 0.0, 0.0,
                 'RADIUS_DWELL', 'HIGH', FALSE, 'MATCHED',
                 '2024-01-01 11:10:00')
            """,
            [str(MMSI_A), port_key],
        )

        # A signal-gap segment for B, so the gap question has a result.
        self.con.execute(
            """
            INSERT INTO fact_vessel_activity
                (activity_id, mmsi, activity_start_timestamp,
                 activity_end_timestamp, activity_state, start_latitude,
                 start_longitude, end_latitude, end_longitude,
                 duration_minutes, distance_nm, average_speed_knots,
                 max_speed_knots, position_count, signal_gap_count)
            VALUES
                (99, ?, '2024-01-01 11:20:00', '2024-01-01 11:30:00',
                 'SIGNAL_GAP', 5.2, 104.0, 5.3, 104.0, 10.0, 6.0,
                 NULL, 10.0, 2, 1)
            """,
            [str(MMSI_B)],
        )

    # -- helpers ----------------------------------------------------------- #

    def _report(self, **kwargs) -> dict:
        return analytics.run_analytics(self.con, **kwargs)

    @staticmethod
    def _result(report: dict, name: str) -> dict:
        for section in report["sections"].values():
            for result in section:
                if result["name"] == name:
                    return result
        raise AssertionError(f"query not found: {name}")

    # -- catalogue and clean run ------------------------------------------ #

    def test_catalogue_covers_every_section(self) -> None:
        queries = analytics.build_queries()
        self.assertEqual(len(queries), 17)
        sections = {q["section"] for q in queries}
        self.assertEqual(sections, set(analytics.SECTION_ORDER))
        self.assertEqual(
            len(queries),
            len({q["name"] for q in queries}),
        )

    def test_clean_warehouse_passes(self) -> None:
        report = self._report()

        self.assertEqual(report["status"], analytics.PASS, report["notes"])
        self.assertEqual(report["summary"]["queries"], 17)
        self.assertEqual(report["summary"]["ran"], 17)
        self.assertEqual(report["summary"]["skipped"], 0)
        for section, results in report["sections"].items():
            self.assertTrue(results, section)
            for result in results:
                self.assertIn(
                    result["status"],
                    (analytics.STATUS_OK, analytics.STATUS_EMPTY),
                    result,
                )

    def test_report_is_json_serialisable(self) -> None:
        report = self._report()
        decoded = json.loads(json.dumps(report, default=str))
        self.assertEqual(decoded["status"], report["status"])
        self.assertEqual(decoded["summary"], report["summary"])

    # -- vessel movement --------------------------------------------------- #

    def test_vessel_distance_includes_every_observed_vessel(self) -> None:
        result = self._result(self._report(), "vessel_distance")
        self.assertEqual(result["status"], analytics.STATUS_OK)
        self.assertEqual(result["row_count"], 2)
        rows = {row[0]: row for row in result["rows"]}
        self.assertIn(str(MMSI_A), rows)
        self.assertIn(str(MMSI_B), rows)
        # B moved two 0.1-degree legs, roughly 12 nautical miles.
        self.assertAlmostEqual(rows[str(MMSI_B)][2], 12.0, delta=0.5)
        # A never moved.
        self.assertEqual(rows[str(MMSI_A)][2], 0.0)

    def test_vessel_activity_and_stationary(self) -> None:
        report = self._report()
        activity = self._result(report, "vessel_activity")
        stationary = self._result(report, "vessel_stationary")
        self.assertEqual(activity["row_count"], 2)
        self.assertEqual(stationary["row_count"], 2)
        moving = {row[0]: row[2] for row in activity["rows"]}
        still = {row[0]: row[2] for row in stationary["rows"]}
        self.assertGreater(moving[str(MMSI_B)], 0)
        self.assertEqual(moving[str(MMSI_A)], 0.0)
        self.assertGreater(still[str(MMSI_A)], 0)
        self.assertEqual(still[str(MMSI_B)], 0.0)

    def test_vessel_gaps(self) -> None:
        result = self._result(self._report(), "vessel_gaps")
        self.assertEqual(result["status"], analytics.STATUS_OK)
        self.assertEqual(result["row_count"], 1)
        row = result["rows"][0]
        self.assertEqual(row[0], str(MMSI_B))
        self.assertEqual(row[2], 1)
        self.assertEqual(row[3], 10.0)

    # -- maritime traffic -------------------------------------------------- #

    def test_area_traffic(self) -> None:
        report = self._report()
        observations = self._result(report, "area_observations")
        vessels = self._result(report, "area_vessels")
        self.assertEqual(observations["row_count"], 1)
        self.assertEqual(observations["rows"][0][1], "Test Area")
        self.assertEqual(observations["rows"][0][3], 6)
        self.assertEqual(observations["rows"][0][4], 2)
        self.assertEqual(vessels["rows"][0][2], 2)

    def test_traffic_by_day(self) -> None:
        result = self._result(self._report(), "traffic_by_day")
        self.assertEqual(result["row_count"], 1)
        row = result["rows"][0]
        self.assertEqual(str(row[0]), "2024-01-01")
        self.assertEqual(row[3], 6)
        self.assertEqual(row[4], 2)

    # -- ports ------------------------------------------------------------- #

    def test_port_visits_and_dwell(self) -> None:
        report = self._report()
        visits = self._result(report, "port_visits")
        dwell = self._result(report, "port_dwell")
        self.assertEqual(visits["row_count"], 1)
        row = visits["rows"][0]
        self.assertEqual(row[1], PORT_A)
        self.assertEqual(row[4], 2)
        self.assertEqual(row[5], 1)
        self.assertEqual(row[6], 15.0)

        self.assertEqual(dwell["row_count"], 1)
        dwell_row = dwell["rows"][0]
        self.assertEqual(dwell_row[2], 2)
        self.assertEqual(dwell_row[3], 15.0)
        self.assertEqual(dwell_row[4], 10.0)
        self.assertEqual(dwell_row[5], 20.0)

    def test_repeat_visits_and_intervals(self) -> None:
        report = self._report()
        repeat = self._result(report, "repeat_visits")
        intervals = self._result(report, "port_call_intervals")

        self.assertEqual(repeat["row_count"], 1)
        self.assertEqual(repeat["rows"][0][0], str(MMSI_A))
        self.assertEqual(repeat["rows"][0][4], 2)

        self.assertEqual(intervals["row_count"], 1)
        interval = intervals["rows"][0]
        self.assertEqual(interval[2], PORT_A)
        self.assertEqual(interval[3], PORT_A)
        # 10:20 departure -> 11:00 arrival = 40 minutes = 0.67 hours.
        self.assertAlmostEqual(interval[6], 0.67, delta=0.01)

    # -- voyages ----------------------------------------------------------- #

    def test_reported_destinations_and_presence(self) -> None:
        report = self._report()
        destinations = self._result(report, "reported_destinations")
        presence = self._result(report, "destination_presence")

        self.assertEqual(destinations["row_count"], 2)
        reported = {row[0]: row[2] for row in destinations["rows"]}
        self.assertEqual(reported[str(MMSI_A)], "PORT A")
        self.assertEqual(reported[str(MMSI_B)], "NOWHERE")

        presence_rows = {row[0]: row for row in presence["rows"]}
        matched = presence_rows[str(MMSI_A)]
        self.assertEqual(matched[3], 2)
        self.assertEqual(matched[4], 2)
        self.assertTrue(matched[5])
        unmatched = presence_rows[str(MMSI_B)]
        self.assertEqual(unmatched[3], 0)
        self.assertFalse(unmatched[5])

    # -- data quality ------------------------------------------------------ #

    def test_destination_match_counts(self) -> None:
        result = self._result(self._report(), "destination_match")
        rows = {row[0]: row for row in result["rows"]}
        self.assertEqual(rows["MATCHED"][1], 2)
        self.assertEqual(rows["MATCHED"][2], 1)

    def test_area_coverage(self) -> None:
        result = self._result(self._report(), "area_coverage")
        row = result["rows"][0]
        self.assertEqual(row[0], 6)
        self.assertEqual(row[1], 6)
        self.assertEqual(row[2], 100.0)

    def test_speed_difference(self) -> None:
        result = self._result(self._report(), "speed_difference")
        row = result["rows"][0]
        self.assertEqual(row[0], 6)
        self.assertEqual(row[1], 4)
        self.assertGreater(row[2], 0)
        self.assertGreater(row[3], 0)
        self.assertGreater(row[4], 0)

    # -- partial database and CLI ----------------------------------------- #

    def test_empty_database_skips_every_query(self) -> None:
        path = os.path.join(self.tmp, "empty.duckdb")
        duckdb.connect(path).close()

        con = duckdb.connect(path, read_only=True)
        try:
            report = analytics.run_analytics(con)
        finally:
            con.close()

        self.assertEqual(report["status"], analytics.SKIP)
        self.assertEqual(report["summary"]["skipped"], 17)
        self.assertEqual(report["summary"]["ran"], 0)

    def test_partial_database_reports_partial(self) -> None:
        path = os.path.join(self.tmp, "partial.duckdb")
        con = duckdb.connect(path)
        con.execute(
            "CREATE TABLE fact_port_calls "
            "(mmsi VARCHAR, destination_match_status VARCHAR)"
        )
        con.close()

        con = duckdb.connect(path, read_only=True)
        try:
            report = analytics.run_analytics(con)
        finally:
            con.close()

        self.assertEqual(report["status"], analytics.PARTIAL)
        self.assertGreater(report["summary"]["skipped"], 0)
        self.assertGreater(report["summary"]["ran"], 0)

    def test_cli_writes_json_and_returns_zero(self) -> None:
        report_path = os.path.join(self.tmp, "report.json")

        # The CLI opens the database read-only; release the fixture's
        # read-write connection first.
        self.con.close()
        self.con = None

        stream = io.StringIO()
        with contextlib.redirect_stdout(stream):
            code = analytics.main(
                [
                    "--db",
                    self.db_path,
                    "--json",
                    report_path,
                    "--section",
                    "ports",
                    "--limit",
                    "2",
                ]
            )

        self.assertEqual(code, 0)
        self.assertTrue(os.path.exists(report_path))
        with open(report_path, "r", encoding="utf-8") as hand:
            report = json.load(hand)
        self.assertEqual(report["status"], analytics.PASS)
        self.assertEqual(list(report["sections"]), [analytics.SECTION_PORTS])
        self.assertIn("Analytical validation: PASS", stream.getvalue())


if __name__ == "__main__":
    unittest.main()
