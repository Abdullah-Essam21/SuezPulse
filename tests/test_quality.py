"""Offline tests for the Phase 9 warehouse data-quality audit.

The fixture builds a tiny but complete Gold warehouse with the real transform,
then each test corrupts one invariant and proves the audit catches it.  The
live warehouse under ``data/`` is never touched.  Run with::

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

import quality  # noqa: E402
import transform  # noqa: E402

MMSI_A = 111000111
MMSI_B = 222000222

PORT_A = "SGTST"
PORT_B = "SGTS2"

DATE_START = date(2024, 1, 1)
DATE_END = date(2024, 1, 3)


class QualityAuditTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_quality_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "quality.duckdb")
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

    def tearDown(self) -> None:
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

    # -- helpers ----------------------------------------------------------- #

    def _audit(self) -> dict:
        return quality.run_checks(self.con)

    @staticmethod
    def _check(report: dict, name: str) -> dict:
        for check in report["checks"]:
            if check["name"] == name:
                return check
        raise AssertionError(f"check not found: {name}")

    def _assert_fail(self, report: dict, name: str) -> dict:
        check = self._check(report, name)
        self.assertEqual(check["status"], quality.FAIL, check)
        self.assertGreater(check["violations"], 0, check)
        self.assertEqual(report["status"], quality.FAIL, report["notes"])
        return check

    # -- clean warehouse --------------------------------------------------- #

    def test_clean_warehouse_passes(self) -> None:
        report = self._audit()

        self.assertEqual(report["status"], quality.PASS, report["notes"])
        self.assertEqual(report["summary"]["failed"], 0)
        self.assertEqual(report["summary"]["warned"], 0)
        self.assertEqual(report["summary"]["skipped"], 0)
        self.assertEqual(report["summary"]["violations"], 0)
        for category, status in report["categories"].items():
            self.assertEqual(status, quality.PASS, category)
        for check in report["checks"]:
            self.assertEqual(check["status"], quality.PASS, check)

    def test_report_is_json_serialisable(self) -> None:
        report = self._audit()
        encoded = json.dumps(report)
        decoded = json.loads(encoded)
        self.assertEqual(decoded["status"], report["status"])
        self.assertEqual(decoded["summary"], report["summary"])

    # -- referential integrity -------------------------------------------- #

    def test_referential_port_call_orphan_fails(self) -> None:
        self.con.execute("UPDATE fact_port_calls SET port_key = 999999")
        report = self._audit()
        check = self._assert_fail(
            report, "referential.fact_port_calls.port_key"
        )
        self.assertEqual(check["violations"], 1)

    def test_referential_maritime_area_orphan_fails(self) -> None:
        self.con.execute(
            """
            UPDATE fact_position_reports
            SET maritime_area_key = 999999
            WHERE report_id = (
                SELECT min(report_id) FROM fact_position_reports
            )
            """
        )
        report = self._audit()
        check = self._assert_fail(
            report, "referential.fact_position_reports.maritime_area_key"
        )
        self.assertEqual(check["violations"], 1)

    # -- uniqueness -------------------------------------------------------- #

    def test_duplicate_port_call_key_fails(self) -> None:
        self.con.execute(
            "INSERT INTO fact_port_calls SELECT * FROM fact_port_calls"
        )
        report = self._audit()
        check = self._assert_fail(
            report, "uniqueness.fact_port_calls.port_call_key"
        )
        self.assertEqual(check["violations"], 1)

    def test_duplicate_daily_grain_fails(self) -> None:
        self.con.execute(
            """
            INSERT INTO fact_daily_vessel_activity
            SELECT * FROM fact_daily_vessel_activity
            WHERE mmsi = ?
            """,
            [str(MMSI_A)],
        )
        report = self._audit()
        self._assert_fail(
            report, "uniqueness.fact_daily_vessel_activity.grain"
        )

    # -- temporal integrity ------------------------------------------------ #

    def test_port_call_departure_before_arrival_fails(self) -> None:
        self.con.execute(
            """
            UPDATE fact_port_calls
            SET departure_timestamp = arrival_timestamp - INTERVAL 1 MINUTE
            """
        )
        report = self._audit()
        check = self._assert_fail(
            report, "temporal.fact_port_calls.arrival_before_departure"
        )
        self.assertEqual(check["violations"], 1)

    def test_previous_timestamp_after_timestamp_fails(self) -> None:
        self.con.execute(
            """
            UPDATE fact_position_reports
            SET previous_timestamp_utc = timestamp_utc + INTERVAL 1 MINUTE
            WHERE previous_timestamp_utc IS NOT NULL
            """
        )
        report = self._audit()
        self._assert_fail(
            report, "temporal.fact_position_reports.previous_before_timestamp"
        )

    def test_negative_elapsed_seconds_fails(self) -> None:
        self.con.execute(
            """
            UPDATE fact_position_reports
            SET elapsed_seconds = -1.0
            WHERE elapsed_seconds IS NOT NULL
            """
        )
        report = self._audit()
        self._assert_fail(
            report, "temporal.fact_position_reports.non_negative_elapsed"
        )

    # -- geographic integrity --------------------------------------------- #

    def test_out_of_range_position_coordinates_fail(self) -> None:
        self.con.execute(
            """
            UPDATE fact_position_reports
            SET latitude = 91.0
            WHERE latitude IS NOT NULL
            """
        )
        report = self._audit()
        self._assert_fail(
            report, "geographic.fact_position_reports.coordinates"
        )

    def test_out_of_range_port_coordinates_fail(self) -> None:
        # The real dim_port has a CHECK constraint, so corrupt a scratch table
        # with the same shape to prove the audit's own guard works.
        path = os.path.join(self.tmp, "scratch_port.duckdb")
        con = duckdb.connect(path)
        con.execute(
            """
            CREATE TABLE dim_port (
                port_key BIGINT,
                port_code VARCHAR,
                latitude DOUBLE,
                longitude DOUBLE
            )
            """
        )
        con.execute(
            "INSERT INTO dim_port VALUES (1, 'SGTST', 1.0, 181.0)"
        )
        try:
            report = quality.run_checks(con)
        finally:
            con.close()
        self._assert_fail(report, "geographic.dim_port.coordinates")

    def test_duplicate_port_code_fails(self) -> None:
        path = os.path.join(self.tmp, "scratch_ports_unique.duckdb")
        con = duckdb.connect(path)
        con.execute(
            """
            CREATE TABLE dim_port (
                port_key BIGINT,
                port_code VARCHAR,
                latitude DOUBLE,
                longitude DOUBLE
            )
            """
        )
        con.execute(
            """
            INSERT INTO dim_port VALUES
                (1, 'SGTST', 1.0, 103.0),
                (2, 'SGTST', 2.0, 103.0)
            """
        )
        try:
            report = quality.run_checks(con)
        finally:
            con.close()
        check = self._assert_fail(
            report, "uniqueness.dim_port.port_code"
        )
        self.assertEqual(check["violations"], 1)

    def test_duplicate_maritime_area_source_id_fails(self) -> None:
        path = os.path.join(self.tmp, "scratch_areas_unique.duckdb")
        con = duckdb.connect(path)
        con.execute(
            """
            CREATE TABLE dim_maritime_area (
                maritime_area_key BIGINT,
                source_area_id VARCHAR,
                centroid_lat DOUBLE,
                centroid_lon DOUBLE
            )
            """
        )
        con.execute(
            """
            INSERT INTO dim_maritime_area VALUES
                (1, 'MRGID_EEZ_1', 1.0, 103.0),
                (2, 'MRGID_EEZ_1', 2.0, 103.0)
            """
        )
        try:
            report = quality.run_checks(con)
        finally:
            con.close()
        check = self._assert_fail(
            report, "uniqueness.dim_maritime_area.source_area_id"
        )
        self.assertEqual(check["violations"], 1)

    # -- movement integrity ------------------------------------------------ #

    def test_impossible_speed_is_a_warning(self) -> None:
        self.con.execute(
            """
            UPDATE fact_position_reports
            SET calculated_speed_knots = 100.0,
                is_invalid_movement = TRUE
            WHERE calculated_speed_knots IS NOT NULL
            """
        )
        report = self._audit()

        check = self._check(
            report, "movement.fact_position_reports.impossible_speed"
        )
        self.assertEqual(check["status"], quality.WARN, check)
        self.assertGreater(check["violations"], 0, check)
        self.assertEqual(report["status"], quality.WARN, report["notes"])
        # The flags agree with the rule, so this is a warning, not a failure.
        self.assertEqual(
            self._check(
                report, "movement.fact_position_reports.flag_consistency"
            )["status"],
            quality.PASS,
        )

    def test_negative_distance_fails(self) -> None:
        self.con.execute(
            """
            UPDATE fact_position_reports
            SET distance_from_previous_nm = -1.0
            WHERE distance_from_previous_nm IS NOT NULL
            """
        )
        report = self._audit()
        self._assert_fail(
            report, "movement.fact_position_reports.impossible_distance"
        )

    def test_zero_time_jump_is_a_warning(self) -> None:
        self.con.execute(
            """
            UPDATE fact_position_reports
            SET elapsed_seconds = 0.0,
                distance_from_previous_nm = 1.0,
                calculated_speed_knots = NULL,
                is_invalid_movement = TRUE
            WHERE previous_timestamp_utc IS NOT NULL
            """
        )
        report = self._audit()

        check = self._check(
            report, "movement.fact_position_reports.zero_time_jump"
        )
        self.assertEqual(check["status"], quality.WARN, check)
        self.assertGreater(check["violations"], 0, check)
        self.assertEqual(report["status"], quality.WARN, report["notes"])

    def test_inconsistent_invalid_movement_flag_fails(self) -> None:
        self.con.execute(
            """
            UPDATE fact_position_reports
            SET is_invalid_movement = TRUE
            WHERE COALESCE(is_invalid_movement, FALSE) = FALSE
              AND previous_timestamp_utc IS NOT NULL
            """
        )
        report = self._audit()
        self._assert_fail(
            report, "movement.fact_position_reports.flag_consistency"
        )

    # -- partial database and CLI ----------------------------------------- #

    def test_empty_database_skips_every_check(self) -> None:
        path = os.path.join(self.tmp, "empty.duckdb")
        empty = duckdb.connect(path)
        empty.close()

        con = duckdb.connect(path, read_only=True)
        try:
            report = quality.run_checks(con)
        finally:
            con.close()

        self.assertEqual(report["status"], quality.SKIP)
        self.assertEqual(report["summary"]["skipped"], len(report["checks"]))
        self.assertEqual(report["summary"]["failed"], 0)

    def test_cli_writes_json_and_returns_zero_for_skip(self) -> None:
        path = os.path.join(self.tmp, "cli.duckdb")
        duckdb.connect(path).close()
        report_path = os.path.join(self.tmp, "report.json")

        stream = io.StringIO()
        with contextlib.redirect_stdout(stream):
            code = quality.main(
                ["--db", path, "--json", report_path]
            )

        self.assertEqual(code, 0)
        self.assertTrue(os.path.exists(report_path))
        with open(report_path, "r", encoding="utf-8") as hand:
            report = json.load(hand)
        self.assertEqual(report["status"], quality.SKIP)
        self.assertIn("Data quality audit: SKIP", stream.getvalue())


if __name__ == "__main__":
    unittest.main()
