"""Offline tests for the Phase 4 position movement enrichment.

Every test runs against a throw-away DuckDB file with a minimal Bronze
fixture, so the live warehouse under ``data/`` is never touched.  Run with::

    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta

import duckdb

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import publish  # noqa: E402
import transform  # noqa: E402

MMSI = 123456789
T0 = datetime(2024, 1, 1, 0, 0, 0)


class PositionMovementTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_movement_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "movement.duckdb")
        self.con = duckdb.connect(self.db_path)
        self._create_bronze()

    def tearDown(self) -> None:
        self.con.close()
        self._tmp.cleanup()

    # -- helpers ----------------------------------------------------------- #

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

    def _insert_position(
        self,
        ts_utc: datetime,
        latitude: float,
        longitude: float,
        speed_over_ground: float = 10.0,
        course_over_ground: float = 90.0,
        *,
        received_at: datetime | None = None,
        mmsi: int = MMSI,
    ) -> None:
        received = received_at if received_at is not None else ts_utc
        payload = {
            "MessageType": "PositionReport",
            "MetaData": {
                "MMSI": mmsi,
                "MMSI_String": str(mmsi),
                "ShipName": f"VESSEL {mmsi}",
                "latitude": latitude,
                "longitude": longitude,
                "time_utc": ts_utc.strftime("%Y-%m-%d %H:%M:%S.000000000 +0000 UTC"),
            },
            "Message": {
                "PositionReport": {
                    "UserID": mmsi,
                    "MessageID": 1,
                    "Latitude": latitude,
                    "Longitude": longitude,
                    "Sog": speed_over_ground,
                    "Cog": course_over_ground,
                    "TrueHeading": int(course_over_ground),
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
            [received, json.dumps(payload)],
        )

    def _fact_rows(self) -> list[dict]:
        cursor = self.con.execute(
            """
            SELECT report_id, mmsi, timestamp_utc, latitude, longitude,
                   speed_over_ground, course_over_ground,
                   previous_timestamp_utc, previous_latitude, previous_longitude,
                   elapsed_seconds, distance_from_previous_nm,
                   calculated_speed_knots, speed_difference_knots,
                   course_change_degrees, is_signal_gap, is_invalid_movement
            FROM fact_position_reports
            ORDER BY timestamp_utc, report_id
            """
        )
        columns = [description[0] for description in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]

    def _count(self, table: str) -> int:
        return int(self.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])

    # -- first observation -------------------------------------------------- #

    def test_first_observation_has_no_movement(self) -> None:
        self._insert_position(T0, 1.0, 103.0, 12.0, 90.0)

        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["movement_quality"]["status"], "PASS")
        self.assertEqual(result["movement_quality"]["rows"], 1)
        self.assertEqual(result["movement_quality"]["first_observations"], 1)
        self.assertEqual(result["movement_quality"]["movement_rows"], 0)

        row = self._fact_rows()[0]
        self.assertIsNone(row["previous_timestamp_utc"])
        self.assertIsNone(row["previous_latitude"])
        self.assertIsNone(row["previous_longitude"])
        self.assertIsNone(row["elapsed_seconds"])
        self.assertIsNone(row["distance_from_previous_nm"])
        self.assertIsNone(row["calculated_speed_knots"])
        self.assertIsNone(row["speed_difference_knots"])
        self.assertIsNone(row["course_change_degrees"])
        self.assertFalse(row["is_signal_gap"])
        self.assertFalse(row["is_invalid_movement"])

    # -- formulas ----------------------------------------------------------- #

    def test_distance_elapsed_speed_and_speed_difference(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 15.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=10), 0.0, 0.05, 15.0, 90.0)

        result = transform.run_transform(self.con)

        self.assertEqual(result["movement_quality"]["status"], "PASS")
        rows = self._fact_rows()
        self.assertEqual(len(rows), 2)

        first, second = rows
        self.assertIsNone(first["previous_timestamp_utc"])
        self.assertEqual(second["previous_timestamp_utc"], T0)
        self.assertAlmostEqual(second["previous_latitude"], 0.0)
        self.assertAlmostEqual(second["previous_longitude"], 0.0)
        self.assertAlmostEqual(second["elapsed_seconds"], 600.0)
        self.assertAlmostEqual(second["distance_from_previous_nm"], 3.002, places=2)
        self.assertAlmostEqual(second["calculated_speed_knots"], 18.012, places=2)
        self.assertAlmostEqual(second["speed_difference_knots"], 3.012, places=2)
        self.assertAlmostEqual(second["course_change_degrees"], 0.0)
        self.assertFalse(second["is_signal_gap"])
        self.assertFalse(second["is_invalid_movement"])

        # The original AIS measurements are preserved verbatim.
        self.assertAlmostEqual(second["speed_over_ground"], 15.0)
        self.assertAlmostEqual(second["course_over_ground"], 90.0)

    def test_course_change_is_signed_shortest_turn(self) -> None:
        self._insert_position(T0, 1.0, 103.0, 0.0, 350.0)
        self._insert_position(T0 + timedelta(minutes=1), 1.0, 103.0, 0.0, 10.0)
        self._insert_position(T0 + timedelta(minutes=2), 1.0, 103.0, 0.0, 350.0)

        transform.run_transform(self.con)

        rows = self._fact_rows()
        self.assertAlmostEqual(rows[1]["course_change_degrees"], 20.0)
        self.assertAlmostEqual(rows[2]["course_change_degrees"], -20.0)

    # -- signal gaps and invalid movement ----------------------------------- #

    def test_signal_gap_uses_configured_threshold(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 5.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=31), 0.0, 0.01, 5.0, 90.0)

        transform.run_transform(self.con)

        second = self._fact_rows()[1]
        self.assertTrue(second["is_signal_gap"])
        self.assertFalse(second["is_invalid_movement"])

    def test_custom_thresholds_are_applied(self) -> None:
        # 45 minutes apart and a very low plausible-speed ceiling.
        self._insert_position(T0, 0.0, 0.0, 0.5, 90.0)
        self._insert_position(T0 + timedelta(minutes=45), 0.0, 0.01, 0.5, 90.0)

        result = transform.run_transform(
            self.con,
            gap_threshold_minutes=60.0,
            max_plausible_speed_knots=0.5,
        )

        second = self._fact_rows()[1]
        self.assertFalse(second["is_signal_gap"])
        self.assertTrue(second["is_invalid_movement"])
        self.assertEqual(result["movement_quality"]["status"], "PASS")

    def test_impossible_jump_is_flagged_not_rejected(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 10.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=1), 0.0, 1.0, 10.0, 90.0)

        transform.run_transform(self.con)

        second = self._fact_rows()[1]
        self.assertGreater(second["calculated_speed_knots"], 60.0)
        self.assertTrue(second["is_invalid_movement"])
        self.assertFalse(second["is_signal_gap"])

    # -- incremental behaviour ---------------------------------------------- #

    def test_incremental_run_uses_existing_fact_as_predecessor(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 10.0, 90.0)
        transform.run_transform(self.con)

        self._insert_position(T0 + timedelta(minutes=10), 0.0, 0.05, 10.0, 90.0)
        transform.run_transform(self.con)

        rows = self._fact_rows()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1]["previous_timestamp_utc"], T0)
        self.assertAlmostEqual(rows[1]["elapsed_seconds"], 600.0)
        self.assertAlmostEqual(rows[1]["distance_from_previous_nm"], 3.002, places=2)

    def test_late_arrival_repairs_the_following_row(self) -> None:
        # First run sees 00:00 and 00:20, so 00:20 points back at 00:00.
        self._insert_position(T0, 0.0, 0.0, 10.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=20), 0.0, 0.10, 10.0, 90.0)
        transform.run_transform(self.con)

        before = self._fact_rows()
        self.assertEqual(before[1]["previous_timestamp_utc"], T0)
        self.assertAlmostEqual(before[1]["distance_from_previous_nm"], 6.004, places=2)

        # A delayed report for 00:10 arrives afterwards.  It must become the
        # predecessor of the 00:20 row, not just be inserted on its own.
        self._insert_position(
            T0 + timedelta(minutes=10),
            0.0,
            0.05,
            10.0,
            90.0,
            received_at=T0 + timedelta(minutes=30),
        )
        transform.run_transform(self.con)

        rows = self._fact_rows()
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[1]["timestamp_utc"], T0 + timedelta(minutes=10))
        self.assertEqual(rows[1]["previous_timestamp_utc"], T0)
        self.assertEqual(rows[2]["previous_timestamp_utc"], T0 + timedelta(minutes=10))
        self.assertAlmostEqual(rows[2]["distance_from_previous_nm"], 3.002, places=2)

    def test_repeated_transform_is_idempotent(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 10.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=10), 0.0, 0.05, 10.0, 90.0)
        transform.run_transform(self.con)
        before = self._fact_rows()

        result = transform.run_transform(self.con)
        after = self._fact_rows()

        self.assertEqual(result["status"], "ok")
        self.assertEqual(self._count("fact_position_reports"), 2)
        self.assertEqual(before, after)

    def test_backfill_restores_legacy_rows_once(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 10.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=10), 0.0, 0.05, 10.0, 90.0)
        transform.run_transform(self.con)

        # Simulate a pre-Phase-4 database: derived columns are NULL and the
        # movement marker is absent, while the facts themselves remain.
        self.con.execute(
            """
            UPDATE fact_position_reports SET
                previous_timestamp_utc    = NULL,
                previous_latitude         = NULL,
                previous_longitude        = NULL,
                elapsed_seconds           = NULL,
                distance_from_previous_nm = NULL,
                calculated_speed_knots    = NULL,
                speed_difference_knots    = NULL,
                course_change_degrees     = NULL,
                is_signal_gap             = NULL,
                is_invalid_movement       = NULL
            """
        )
        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.MOVEMENT_MARKER],
        )

        result = transform.run_transform(self.con)

        self.assertEqual(result["movement_quality"]["status"], "PASS")
        rows = self._fact_rows()
        self.assertEqual(rows[1]["previous_timestamp_utc"], T0)
        self.assertAlmostEqual(rows[1]["elapsed_seconds"], 600.0)
        self.assertAlmostEqual(rows[1]["distance_from_previous_nm"], 3.002, places=2)
        self.assertEqual(
            self.con.execute(
                "SELECT count(*) FROM transform_state WHERE pipeline = ?",
                [transform.MOVEMENT_MARKER],
            ).fetchone()[0],
            1,
        )

    def test_full_refresh_rebuilds_movement_metrics(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 10.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=10), 0.0, 0.05, 10.0, 90.0)
        transform.run_transform(self.con)

        result = transform.run_transform(self.con, full_refresh=True)

        self.assertEqual(result["movement_quality"]["status"], "PASS")
        self.assertEqual(self._count("fact_position_reports"), 2)
        rows = self._fact_rows()
        self.assertEqual(rows[1]["previous_timestamp_utc"], T0)
        self.assertAlmostEqual(rows[1]["distance_from_previous_nm"], 3.002, places=2)

    # -- quality ------------------------------------------------------------ #

    def test_quality_reports_empty_fact_table_as_warning(self) -> None:
        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["movement_quality"]["status"], "WARN")
        self.assertEqual(result["movement_quality"]["rows"], 0)

    def test_quality_fails_on_inconsistent_signal_gap_flag(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 10.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=10), 0.0, 0.05, 10.0, 90.0)
        transform.run_transform(self.con)

        self.con.execute(
            "UPDATE fact_position_reports SET is_signal_gap = TRUE "
            "WHERE elapsed_seconds IS NOT NULL"
        )

        quality = transform.validate_position_movement(self.con)
        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["signal_gap_inconsistent"], 1)

    def test_quality_fails_on_negative_elapsed_time(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 10.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=10), 0.0, 0.05, 10.0, 90.0)
        transform.run_transform(self.con)

        self.con.execute(
            "UPDATE fact_position_reports SET elapsed_seconds = -1 "
            "WHERE elapsed_seconds IS NOT NULL"
        )

        quality = transform.validate_position_movement(self.con)
        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["negative_elapsed"], 1)

    # -- schema / publish --------------------------------------------------- #

    def test_fact_table_has_all_phase_four_columns(self) -> None:
        transform.run_transform(self.con)
        columns = [
            row[0]
            for row in self.con.execute(
                "DESCRIBE fact_position_reports"
            ).fetchall()
        ]
        for column in (
            "previous_timestamp_utc",
            "previous_latitude",
            "previous_longitude",
            "elapsed_seconds",
            "distance_from_previous_nm",
            "calculated_speed_knots",
            "speed_difference_knots",
            "course_change_degrees",
            "is_signal_gap",
            "is_invalid_movement",
        ):
            self.assertIn(column, columns)

    def test_publish_includes_movement_columns(self) -> None:
        self._insert_position(T0, 0.0, 0.0, 10.0, 90.0)
        self._insert_position(T0 + timedelta(minutes=10), 0.0, 0.05, 10.0, 90.0)
        transform.run_transform(self.con)

        target = os.path.join(self.tmp, "serving.duckdb")
        publish.publish(
            self.con,
            publish.MODE_DUCKDB,
            duckdb_path=target,
            parquet_dir=os.path.join(self.tmp, "unused_parquet"),
        )

        reader = duckdb.connect(target, read_only=True)
        try:
            columns = [
                row[0]
                for row in reader.execute(
                    "DESCRIBE fact_position_reports"
                ).fetchall()
            ]
            self.assertIn("previous_timestamp_utc", columns)
            self.assertIn("distance_from_previous_nm", columns)
            self.assertIn("is_invalid_movement", columns)
            self.assertEqual(
                reader.execute(
                    "SELECT count(*) FROM fact_position_reports"
                ).fetchone()[0],
                2,
            )
        finally:
            reader.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
