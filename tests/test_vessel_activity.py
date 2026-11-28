"""Offline tests for the Phase 6 vessel activity segmentation.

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

T0 = datetime(2024, 1, 1, 0, 0, 0)
MMSI_A = 111000111
MMSI_B = 222000222


class VesselActivityTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_activity_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "activity.duckdb")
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
        speed_over_ground: float | None = 10.0,
        course_over_ground: float = 90.0,
        *,
        received_at: datetime | None = None,
        mmsi: int = MMSI_A,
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

    def _segments(self, mmsi: int | None = None) -> list[dict]:
        where = "" if mmsi is None else "WHERE mmsi = ?"
        params = [] if mmsi is None else [str(mmsi)]
        cursor = self.con.execute(
            f"""
            SELECT activity_id, mmsi, activity_start_timestamp,
                   activity_end_timestamp, activity_state,
                   start_latitude, start_longitude, end_latitude, end_longitude,
                   duration_minutes, distance_nm, average_speed_knots,
                   max_speed_knots, position_count, signal_gap_count
            FROM fact_vessel_activity
            {where}
            ORDER BY mmsi, activity_start_timestamp, activity_id
            """,
            params,
        )
        columns = [description[0] for description in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]

    def _fact_distances(self, mmsi: int = MMSI_A) -> list[float]:
        rows = self.con.execute(
            """
            SELECT distance_from_previous_nm
            FROM fact_position_reports
            WHERE mmsi = ?
            ORDER BY timestamp_utc, report_id
            """,
            [str(mmsi)],
        ).fetchall()
        return [row[0] for row in rows]

    def _count(self, table: str) -> int:
        return int(self.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])

    # -- classification ----------------------------------------------------- #

    def test_speed_bands_are_classified(self) -> None:
        self._insert_position(T0, 1.0, 103.0, 0.5)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 3.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.0, 103.0, 15.0)
        self._insert_position(T0 + timedelta(minutes=30), 1.0, 103.0, 20.0)
        self._insert_position(T0 + timedelta(minutes=40), 1.0, 103.0, None)

        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["activity_quality"]["status"], "PASS")
        self.assertEqual(result["activity_quality"]["rows"], 5)
        self.assertEqual(result["activity_quality"]["covered_positions"], 5)
        self.assertEqual(result["activity_quality"]["source_rows"], 5)

        states = [segment["activity_state"] for segment in self._segments()]
        self.assertEqual(
            states,
            [
                "STATIONARY",
                "SLOW_MOVEMENT",
                "MOVING",
                "HIGH_SPEED",
                "UNKNOWN",
            ],
        )

    # -- segmentation and metrics ------------------------------------------ #

    def test_same_state_groups_into_one_segment(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.01, 10.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.0, 103.02, 10.0)

        result = transform.run_transform(self.con)

        self.assertEqual(result["activity_quality"]["status"], "PASS")
        segments = self._segments()
        self.assertEqual(len(segments), 1)
        segment = segments[0]
        self.assertEqual(segment["activity_state"], "MOVING")
        self.assertEqual(segment["position_count"], 3)
        self.assertAlmostEqual(segment["duration_minutes"], 20.0)
        self.assertEqual(segment["max_speed_knots"], 10.0)
        self.assertAlmostEqual(segment["start_latitude"], 1.0)
        self.assertAlmostEqual(segment["start_longitude"], 103.00)
        self.assertAlmostEqual(segment["end_latitude"], 1.0)
        self.assertAlmostEqual(segment["end_longitude"], 103.02)

        distances = self._fact_distances()
        expected_distance = distances[1] + distances[2]
        self.assertAlmostEqual(segment["distance_nm"], expected_distance, places=9)
        expected_average = expected_distance / (20.0 / 60.0)
        self.assertAlmostEqual(
            segment["average_speed_knots"], expected_average, places=9
        )

    def test_state_change_splits_segments(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.01, 10.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.0, 103.02, 0.1)
        self._insert_position(T0 + timedelta(minutes=30), 1.0, 103.02, 0.1)

        result = transform.run_transform(self.con)

        self.assertEqual(result["activity_quality"]["status"], "PASS")
        segments = self._segments()
        self.assertEqual([s["activity_state"] for s in segments], ["MOVING", "STATIONARY"])
        self.assertEqual([s["position_count"] for s in segments], [2, 2])
        self.assertAlmostEqual(segments[0]["duration_minutes"], 10.0)
        self.assertAlmostEqual(segments[1]["duration_minutes"], 10.0)
        self.assertEqual(segments[1]["distance_nm"], 0.0)

    def test_singleton_segment_has_null_average_speed(self) -> None:
        self._insert_position(T0, 1.0, 103.0, 10.0)

        result = transform.run_transform(self.con)

        self.assertEqual(result["activity_quality"]["status"], "PASS")
        segment = self._segments()[0]
        self.assertEqual(segment["position_count"], 1)
        self.assertEqual(segment["duration_minutes"], 0.0)
        self.assertEqual(segment["distance_nm"], 0.0)
        self.assertIsNone(segment["average_speed_knots"])
        self.assertEqual(segment["max_speed_knots"], 10.0)

    # -- signal gaps -------------------------------------------------------- #

    def test_signal_gap_starts_signal_gap_segment(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=60), 1.0, 103.10, 10.0)
        self._insert_position(T0 + timedelta(minutes=70), 1.0, 103.11, 10.0)

        result = transform.run_transform(self.con)

        self.assertEqual(result["activity_quality"]["status"], "PASS")
        self.assertEqual(result["activity_quality"]["signal_gap_segments"], 1)
        self.assertEqual(result["activity_quality"]["gap_count_without_state"], 0)
        self.assertEqual(result["activity_quality"]["signal_gap_state_without_gap"], 0)

        segments = self._segments()
        self.assertEqual(
            [s["activity_state"] for s in segments],
            ["MOVING", "SIGNAL_GAP", "MOVING"],
        )
        gap_segment = segments[1]
        self.assertEqual(gap_segment["position_count"], 1)
        self.assertEqual(gap_segment["signal_gap_count"], 1)
        self.assertEqual(gap_segment["duration_minutes"], 0.0)
        self.assertEqual(gap_segment["distance_nm"], 0.0)

        # The movement across the gap is not attributed to either segment.
        self.assertEqual(segments[2]["distance_nm"], 0.0)

    # -- incremental behaviour --------------------------------------------- #

    def test_incremental_run_rebuilds_only_affected_vessel(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0, mmsi=MMSI_A)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.01, 10.0, mmsi=MMSI_A)
        self._insert_position(T0, 1.0, 104.00, 10.0, mmsi=MMSI_B)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 104.01, 10.0, mmsi=MMSI_B)

        transform.run_transform(self.con)
        b_before = self._segments(MMSI_B)
        self.assertEqual(len(b_before), 1)
        self.assertEqual(b_before[0]["position_count"], 2)

        self._insert_position(
            T0 + timedelta(minutes=20), 1.0, 103.02, 10.0, mmsi=MMSI_A
        )
        result = transform.run_transform(self.con)

        self.assertEqual(result["activity_quality"]["status"], "PASS")
        a_after = self._segments(MMSI_A)
        b_after = self._segments(MMSI_B)
        self.assertEqual(len(a_after), 1)
        self.assertEqual(a_after[0]["position_count"], 3)
        self.assertEqual(len(b_after), 1)
        self.assertEqual(b_after[0]["activity_id"], b_before[0]["activity_id"])
        self.assertEqual(b_after[0]["position_count"], 2)

    def test_late_arriving_observation_reorders_segments(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.0, 103.02, 10.0)
        transform.run_transform(self.con)

        # Insert a stationary observation between the two moving ones.  Its AIS
        # timestamp is older than the watermark, but it arrives now, so it is
        # inside the Bronze window and must reorder the whole vessel.
        self._insert_position(
            T0 + timedelta(minutes=10),
            1.0,
            103.01,
            0.1,
            received_at=T0 + timedelta(minutes=30),
        )
        result = transform.run_transform(self.con)

        self.assertEqual(result["activity_quality"]["status"], "PASS")
        segments = self._segments()
        self.assertEqual(
            [s["activity_state"] for s in segments],
            ["MOVING", "STATIONARY", "MOVING"],
        )
        self.assertEqual([s["position_count"] for s in segments], [1, 1, 1])

    def test_rerun_without_new_data_is_idempotent(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.01, 10.0)
        transform.run_transform(self.con)
        before = self._segments()

        result = transform.run_transform(self.con)

        self.assertEqual(result["activity_quality"]["status"], "PASS")
        after = self._segments()
        self.assertEqual(len(after), len(before))
        self.assertEqual(after[0]["activity_id"], before[0]["activity_id"])
        self.assertEqual(after[0]["position_count"], before[0]["position_count"])

    def test_backfill_restores_segments_after_marker_removed(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.01, 10.0)
        transform.run_transform(self.con)
        self.assertEqual(self._count("fact_vessel_activity"), 1)

        self.con.execute("DELETE FROM fact_vessel_activity")
        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.ACTIVITY_MARKER],
        )

        result = transform.run_transform(self.con)

        self.assertEqual(result["activity_quality"]["status"], "PASS")
        self.assertEqual(self._count("fact_vessel_activity"), 1)
        marker = self.con.execute(
            "SELECT 1 FROM transform_state WHERE pipeline = ?",
            [transform.ACTIVITY_MARKER],
        ).fetchone()
        self.assertIsNotNone(marker)

    def test_threshold_change_re_segments_all_vessels(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.01, 10.0)
        transform.run_transform(self.con)
        self.assertEqual(self._segments()[0]["activity_state"], "MOVING")

        # 10 knots now falls in the slow band.  The marker signature changes,
        # so every vessel is re-segmented even though no new Bronze arrived.
        result = transform.run_transform(
            self.con,
            activity_stationary_max_knots=0.5,
            activity_slow_max_knots=20.0,
            activity_high_speed_min_knots=25.0,
        )

        self.assertEqual(result["activity_quality"]["status"], "PASS")
        self.assertEqual(self._segments()[0]["activity_state"], "SLOW_MOVEMENT")

    def test_invalid_threshold_order_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            transform.run_transform(
                self.con,
                activity_stationary_max_knots=5.0,
                activity_slow_max_knots=1.0,
            )

    # -- quality and serving ----------------------------------------------- #

    def test_quality_flags_overlapping_segments(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.0, 103.02, 10.0)
        transform.run_transform(self.con)

        # Insert an overlapping segment for the same vessel.  The FK requires
        # the MMSI to exist, which the transform has already ensured.
        self.con.execute(
            """
            INSERT INTO fact_vessel_activity (
                activity_id, mmsi, activity_start_timestamp,
                activity_end_timestamp, activity_state,
                start_latitude, start_longitude, end_latitude, end_longitude,
                duration_minutes, distance_nm, average_speed_knots,
                max_speed_knots, position_count, signal_gap_count
            )
            SELECT
                (SELECT COALESCE(MAX(activity_id), 0) + 1 FROM fact_vessel_activity),
                mmsi,
                activity_start_timestamp + INTERVAL 5 MINUTE,
                activity_end_timestamp,
                'STATIONARY',
                start_latitude, start_longitude, end_latitude, end_longitude,
                5.0, 0.0, 0.0, 0.0, 1, 0
            FROM fact_vessel_activity
            LIMIT 1
            """
        )

        quality = transform.validate_vessel_activity(self.con)

        self.assertEqual(quality["status"], "FAIL")
        self.assertGreaterEqual(quality["overlapping_segments"], 1)

    def test_publish_includes_activity_table(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.01, 10.0)
        transform.run_transform(self.con)

        serving_db = os.path.join(self.tmp, "serving.duckdb")
        serving_parquet = os.path.join(self.tmp, "serving")
        publish.publish(
            self.con,
            publish.MODE_BOTH,
            duckdb_path=serving_db,
            parquet_dir=serving_parquet,
        )

        self.assertIn("fact_vessel_activity", publish.SERVING_TABLES)
        serving = duckdb.connect(serving_db, read_only=True)
        try:
            self.assertEqual(
                int(
                    serving.execute(
                        "SELECT count(*) FROM fact_vessel_activity"
                    ).fetchone()[0]
                ),
                self._count("fact_vessel_activity"),
            )
        finally:
            serving.close()
        self.assertTrue(
            os.path.exists(os.path.join(serving_parquet, "fact_vessel_activity.parquet"))
        )

    def test_full_refresh_rebuilds_activity(self) -> None:
        self._insert_position(T0, 1.0, 103.00, 10.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.01, 10.0)

        result = transform.run_transform(self.con, full_refresh=True)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["activity_quality"]["status"], "PASS")
        self.assertEqual(self._count("fact_vessel_activity"), 1)


if __name__ == "__main__":
    unittest.main()
