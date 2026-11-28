"""Offline tests for the Phase 8 date dimension and daily vessel activity.

Every test runs against a throw-away DuckDB file with a small Bronze fixture
covering a leap day, a midnight crossing, a multi-day signal gap and two ports.
The live warehouse under ``data/`` is never touched.  Run with::

    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from datetime import date, datetime
from unittest import mock

import duckdb

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import publish  # noqa: E402
import transform  # noqa: E402

MMSI_A = 111000111
MMSI_B = 222000222
MMSI_C = 333000333

DATE_START = date(2024, 2, 28)
DATE_END = date(2024, 3, 2)
DATE_KEY_28 = 20240228
DATE_KEY_29 = 20240229
DATE_KEY_01 = 20240301

PORT_A = "SGTST"
PORT_B = "SGTS2"


class DailyActivityTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_daily_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "daily.duckdb")
        self.con = duckdb.connect(self.db_path)
        self._create_bronze()
        self._create_silver_ports()
        self._insert_port(PORT_A, "Port A", 1.0, 103.0)
        self._insert_port(PORT_B, "Port B", 2.0, 103.0)
        self._seed_positions()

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
        ts_utc: datetime,
        latitude: float,
        longitude: float,
        speed_over_ground: float | None,
        *,
        mmsi: int = MMSI_A,
        received_at: datetime | None = None,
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
            [received, json.dumps(payload)],
        )

    def _seed_positions(self) -> None:
        # A: MOVING across midnight, then STATIONARY.  Every interval is at
        # most 30 minutes, so there is no signal gap.
        self._insert_position(
            datetime(2024, 2, 28, 23, 40), 0.5, 103.0, 10.0, mmsi=MMSI_A
        )
        self._insert_position(
            datetime(2024, 2, 29, 0, 10), 0.6, 103.0, 10.0, mmsi=MMSI_A
        )
        self._insert_position(
            datetime(2024, 2, 29, 0, 40), 0.7, 103.0, 10.0, mmsi=MMSI_A
        )
        self._insert_position(
            datetime(2024, 2, 29, 1, 0), 0.8, 103.0, 0.0, mmsi=MMSI_A
        )
        self._insert_position(
            datetime(2024, 2, 29, 1, 30), 0.8, 103.0, 0.0, mmsi=MMSI_A
        )

        # B: a 90-minute silence across midnight, then a second silent hour.
        # The Phase 6 SIGNAL_GAP segment is non-zero (60 min) and must not be
        # counted as activity time.
        self._insert_position(
            datetime(2024, 2, 29, 23, 30), 5.0, 104.0, 0.0, mmsi=MMSI_B
        )
        self._insert_position(
            datetime(2024, 3, 1, 1, 0), 5.1, 104.0, 0.0, mmsi=MMSI_B
        )
        self._insert_position(
            datetime(2024, 3, 1, 2, 0), 5.2, 104.0, 0.0, mmsi=MMSI_B
        )

        # C: a call at port A on both days, plus a second call at port B on
        # the second day.  The long overnight silence is a signal gap.
        self._insert_position(
            datetime(2024, 2, 28, 10, 0), 1.0, 103.0, 2.0, mmsi=MMSI_C
        )
        self._insert_position(
            datetime(2024, 2, 28, 10, 10), 1.0, 103.0, 2.0, mmsi=MMSI_C
        )
        self._insert_position(
            datetime(2024, 2, 28, 10, 20), 10.0, 110.0, 10.0, mmsi=MMSI_C
        )
        self._insert_position(
            datetime(2024, 2, 29, 10, 0), 1.0, 103.0, 2.0, mmsi=MMSI_C
        )
        self._insert_position(
            datetime(2024, 2, 29, 10, 10), 1.0, 103.0, 2.0, mmsi=MMSI_C
        )
        self._insert_position(
            datetime(2024, 2, 29, 10, 30), 2.0, 103.0, 2.0, mmsi=MMSI_C
        )
        self._insert_position(
            datetime(2024, 2, 29, 10, 40), 2.0, 103.0, 2.0, mmsi=MMSI_C
        )

    # -- helpers ----------------------------------------------------------- #

    def _run(
        self,
        *,
        start: date = DATE_START,
        end: date = DATE_END,
        full_refresh: bool = False,
    ) -> dict:
        return transform.run_transform(
            self.con,
            full_refresh=full_refresh,
            date_dim_start=start,
            date_dim_end=end,
        )

    def _daily(self, mmsi: int | None = None) -> dict[int, dict]:
        where = "" if mmsi is None else "WHERE mmsi = ?"
        params = [] if mmsi is None else [str(mmsi)]
        cursor = self.con.execute(
            f"""
            SELECT mmsi, date_key, position_count, distance_traveled_nm,
                   moving_minutes, stationary_minutes, slow_movement_minutes,
                   high_speed_minutes, signal_gap_minutes, port_calls_count,
                   unique_ports_visited, average_speed_knots,
                   maximum_speed_knots, created_at
            FROM fact_daily_vessel_activity
            {where}
            ORDER BY mmsi, date_key
            """,
            params,
        )
        columns = [description[0] for description in cursor.description]
        rows = [dict(zip(columns, row)) for row in cursor.fetchall()]
        if mmsi is not None:
            return {row["date_key"]: row for row in rows}
        return rows

    def _count(self, table: str) -> int:
        return int(
            self.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        )

    def _within_day_distance(self, mmsi: int, date_key: int) -> float:
        """Sum of the fact distances that belong to the day's non-first rows."""
        return float(
            self.con.execute(
                """
                SELECT COALESCE(SUM(distance_from_previous_nm), 0.0)
                FROM (
                    SELECT
                        CAST(strftime(timestamp_utc, '%Y%m%d') AS INTEGER)
                            AS date_key,
                        distance_from_previous_nm,
                        ROW_NUMBER() OVER (
                            PARTITION BY mmsi,
                                CAST(strftime(timestamp_utc, '%Y%m%d') AS INTEGER)
                            ORDER BY timestamp_utc, report_id
                        ) AS rn
                    FROM fact_position_reports
                    WHERE mmsi = ?
                ) t
                WHERE date_key = ? AND rn > 1
                """,
                [str(mmsi), date_key],
            ).fetchone()[0]
        )

    def _marker(self, name: str) -> datetime | None:
        row = self.con.execute(
            "SELECT last_received_at FROM transform_state WHERE pipeline = ?",
            [name],
        ).fetchone()
        return None if row is None else row[0]

    # -- date dimension ---------------------------------------------------- #

    def test_date_dimension_fields_and_leap_year(self) -> None:
        result = self._run()

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["date_dim_quality"]["status"], "PASS")
        self.assertEqual(self._count("dim_date"), 4)

        leap = self.con.execute(
            """
            SELECT date_key, date, year, quarter, month, month_name, week,
                   day_of_month, day_of_week, day_name, is_weekend
            FROM dim_date WHERE date_key = ?
            """,
            [DATE_KEY_29],
        ).fetchone()
        self.assertEqual(leap[0], DATE_KEY_29)
        self.assertEqual(leap[1], date(2024, 2, 29))
        self.assertEqual(leap[2], 2024)
        self.assertEqual(leap[3], 1)
        self.assertEqual(leap[4], 2)
        self.assertEqual(leap[5], "February")
        self.assertEqual(leap[6], 9)  # ISO week
        self.assertEqual(leap[7], 29)
        self.assertEqual(leap[8], 4)  # ISO Thursday
        self.assertEqual(leap[9], "Thursday")
        self.assertFalse(leap[10])

        saturday = self.con.execute(
            "SELECT day_of_week, day_name, is_weekend FROM dim_date "
            "WHERE date_key = 20240302"
        ).fetchone()
        self.assertEqual(saturday, (6, "Saturday", True))

        # There is no 30 February row.
        self.assertIsNone(
            self.con.execute(
                "SELECT 1 FROM dim_date WHERE date_key = 20240230"
            ).fetchone()
        )

    def test_date_range_change_regenerates_and_self_heals(self) -> None:
        self._run()
        self.assertEqual(self._count("dim_date"), 4)

        result = self._run(start=date(2024, 1, 1), end=date(2024, 12, 31))
        self.assertEqual(result["date_dim_quality"]["status"], "PASS")
        self.assertEqual(self._count("dim_date"), 366)  # 2024 is a leap year
        self.assertEqual(result["daily_activity_quality"]["status"], "PASS")

        # Remove one day: the next run must notice and regenerate the range.
        self.con.execute("DELETE FROM dim_date WHERE date_key = 20240615")
        result = self._run(start=date(2024, 1, 1), end=date(2024, 12, 31))
        self.assertEqual(result["date_dim_quality"]["status"], "PASS")
        self.assertEqual(self._count("dim_date"), 366)

    def test_narrow_date_range_reports_orphan_facts(self) -> None:
        # The March 1 fact is outside the configured calendar, so the daily
        # quality check must report it instead of silently dropping it.
        result = self._run(start=date(2024, 2, 1), end=date(2024, 2, 29))

        quality = result["daily_activity_quality"]
        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["orphan_date_keys"], 1)
        self.assertEqual(self._count("dim_date"), 29)

    # -- daily grain and metrics ------------------------------------------ #

    def test_daily_grain_and_position_counts(self) -> None:
        result = self._run()

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["daily_activity_quality"]["status"], "PASS")
        rows = self._daily()
        self.assertEqual(len(rows), 6)

        grain = self.con.execute(
            """
            SELECT mmsi, date_key, count(*)
            FROM fact_daily_vessel_activity
            GROUP BY mmsi, date_key
            HAVING count(*) > 1
            """
        ).fetchall()
        self.assertEqual(grain, [])

        self.assertEqual(self._daily(MMSI_A)[DATE_KEY_28]["position_count"], 1)
        self.assertEqual(self._daily(MMSI_A)[DATE_KEY_29]["position_count"], 4)
        self.assertEqual(self._daily(MMSI_B)[DATE_KEY_29]["position_count"], 1)
        self.assertEqual(self._daily(MMSI_B)[DATE_KEY_01]["position_count"], 2)
        self.assertEqual(self._daily(MMSI_C)[DATE_KEY_28]["position_count"], 3)
        self.assertEqual(self._daily(MMSI_C)[DATE_KEY_29]["position_count"], 4)

        total = self.con.execute(
            "SELECT sum(position_count) FROM fact_daily_vessel_activity"
        ).fetchone()[0]
        self.assertEqual(int(total), self._count("fact_position_reports"))

    def test_distance_excludes_cross_midnight_leg(self) -> None:
        self._run()

        a28 = self._daily(MMSI_A)[DATE_KEY_28]
        a29 = self._daily(MMSI_A)[DATE_KEY_29]
        self.assertEqual(a28["distance_traveled_nm"], 0.0)
        self.assertGreater(a29["distance_traveled_nm"], 0.0)

        # The day's first observation carries the leg from the previous day;
        # that leg is not attributed to the new day.
        self.assertAlmostEqual(
            a29["distance_traveled_nm"],
            self._within_day_distance(MMSI_A, DATE_KEY_29),
            places=9,
        )

        b29 = self._daily(MMSI_B)[DATE_KEY_29]
        b01 = self._daily(MMSI_B)[DATE_KEY_01]
        self.assertEqual(b29["distance_traveled_nm"], 0.0)
        self.assertGreater(b01["distance_traveled_nm"], 0.0)
        self.assertAlmostEqual(
            b01["distance_traveled_nm"],
            self._within_day_distance(MMSI_B, DATE_KEY_01),
            places=9,
        )

        for row in self._daily():
            self.assertAlmostEqual(
                row["distance_traveled_nm"],
                self._within_day_distance(row["mmsi"], row["date_key"]),
                places=9,
            )

    def test_activity_minutes_are_prorated_across_midnight(self) -> None:
        self._run()

        a28 = self._daily(MMSI_A)[DATE_KEY_28]
        a29 = self._daily(MMSI_A)[DATE_KEY_29]
        # One 60-minute MOVING segment crosses midnight: 20 + 40.
        self.assertAlmostEqual(a28["moving_minutes"], 20.0)
        self.assertAlmostEqual(a29["moving_minutes"], 40.0)
        self.assertAlmostEqual(a29["stationary_minutes"], 30.0)

        # The 60-minute SIGNAL_GAP segment of B is not activity time.
        b01 = self._daily(MMSI_B)[DATE_KEY_01]
        self.assertEqual(b01["moving_minutes"], 0.0)
        self.assertEqual(b01["stationary_minutes"], 0.0)
        self.assertEqual(b01["slow_movement_minutes"], 0.0)
        self.assertEqual(b01["high_speed_minutes"], 0.0)

        daily_total = float(
            self.con.execute(
                """
                SELECT COALESCE(SUM(
                    moving_minutes + stationary_minutes
                    + slow_movement_minutes + high_speed_minutes
                ), 0.0)
                FROM fact_daily_vessel_activity
                """
            ).fetchone()[0]
        )
        source_total = float(
            self.con.execute(
                """
                SELECT COALESCE(SUM(duration_minutes), 0.0)
                FROM fact_vessel_activity
                WHERE activity_state IN (
                    'STATIONARY', 'SLOW_MOVEMENT', 'MOVING', 'HIGH_SPEED'
                )
                  AND activity_end_timestamp > activity_start_timestamp
                """
            ).fetchone()[0]
        )
        self.assertAlmostEqual(daily_total, source_total, places=6)

    def test_signal_gap_minutes_are_prorated_and_not_double_counted(self) -> None:
        self._run()

        b29 = self._daily(MMSI_B)[DATE_KEY_29]
        b01 = self._daily(MMSI_B)[DATE_KEY_01]
        self.assertAlmostEqual(b29["signal_gap_minutes"], 30.0)
        self.assertAlmostEqual(b01["signal_gap_minutes"], 120.0)

        # C is silent from 10:20 on the 28th to 10:00 on the 29th.
        c28 = self._daily(MMSI_C)[DATE_KEY_28]
        c29 = self._daily(MMSI_C)[DATE_KEY_29]
        self.assertAlmostEqual(c28["signal_gap_minutes"], 820.0)
        self.assertAlmostEqual(c29["signal_gap_minutes"], 600.0)

        daily_gap = float(
            self.con.execute(
                "SELECT COALESCE(SUM(signal_gap_minutes), 0.0) "
                "FROM fact_daily_vessel_activity"
            ).fetchone()[0]
        )
        source_gap = float(
            self.con.execute(
                """
                SELECT COALESCE(SUM(
                    date_diff(
                        'millisecond', previous_timestamp_utc, timestamp_utc
                    ) / 60000.0
                ), 0.0)
                FROM fact_position_reports
                WHERE COALESCE(is_signal_gap, FALSE)
                  AND previous_timestamp_utc IS NOT NULL
                  AND timestamp_utc > previous_timestamp_utc
                """
            ).fetchone()[0]
        )
        self.assertAlmostEqual(daily_gap, source_gap, places=6)
        self.assertAlmostEqual(daily_gap, 1570.0, places=6)

    def test_port_metrics_counted_by_arrival_date(self) -> None:
        self._run()

        c28 = self._daily(MMSI_C)[DATE_KEY_28]
        c29 = self._daily(MMSI_C)[DATE_KEY_29]
        self.assertEqual(c28["port_calls_count"], 1)
        self.assertEqual(c28["unique_ports_visited"], 1)
        self.assertEqual(c29["port_calls_count"], 2)
        self.assertEqual(c29["unique_ports_visited"], 2)

        for row in self._daily(MMSI_A).values():
            self.assertEqual(row["port_calls_count"], 0)
            self.assertEqual(row["unique_ports_visited"], 0)
        for row in self._daily(MMSI_B).values():
            self.assertEqual(row["port_calls_count"], 0)

        total = int(
            self.con.execute(
                "SELECT sum(port_calls_count) FROM fact_daily_vessel_activity"
            ).fetchone()[0]
        )
        self.assertEqual(total, self._count("fact_port_calls"))
        self.assertEqual(total, 3)

    def test_speed_metrics_use_reported_speed(self) -> None:
        self._run()

        a28 = self._daily(MMSI_A)[DATE_KEY_28]
        a29 = self._daily(MMSI_A)[DATE_KEY_29]
        self.assertAlmostEqual(a28["average_speed_knots"], 10.0)
        self.assertAlmostEqual(a28["maximum_speed_knots"], 10.0)
        self.assertAlmostEqual(a29["average_speed_knots"], 5.0)
        self.assertAlmostEqual(a29["maximum_speed_knots"], 10.0)

        c28 = self._daily(MMSI_C)[DATE_KEY_28]
        self.assertAlmostEqual(c28["average_speed_knots"], 14.0 / 3.0, places=6)
        self.assertAlmostEqual(c28["maximum_speed_knots"], 10.0)

        for row in self._daily():
            self.assertLessEqual(
                row["average_speed_knots"], row["maximum_speed_knots"] + 1e-9
            )

    # -- incremental / backfill / refresh --------------------------------- #

    def test_idempotent_rerun(self) -> None:
        self._run()
        first = self._daily()
        dim_rows = self._count("dim_date")
        daily_marker = self._marker("daily_activity_v1")
        dim_marker = self._marker("dim_date_v1")

        result = self._run()
        second = self._daily()

        self.assertEqual(result["daily_activity_quality"]["status"], "PASS")
        self.assertEqual(first, second)
        self.assertEqual(self._count("dim_date"), dim_rows)
        self.assertEqual(self._marker("daily_activity_v1"), daily_marker)
        self.assertEqual(self._marker("dim_date_v1"), dim_marker)

    def test_late_arrival_rebuilds_only_affected_vessel(self) -> None:
        self._run()
        before_b = self._daily(MMSI_B)
        before_c = self._daily(MMSI_C)

        # A late position whose timestamp is between existing reports but whose
        # arrival is new: the whole vessel history must be rebuilt.
        self._insert_position(
            datetime(2024, 2, 28, 23, 50),
            0.55,
            103.0,
            10.0,
            mmsi=MMSI_A,
            received_at=datetime(2024, 3, 2, 12, 0),
        )
        result = self._run()

        self.assertEqual(result["daily_activity_quality"]["status"], "PASS")
        a28 = self._daily(MMSI_A)[DATE_KEY_28]
        a29 = self._daily(MMSI_A)[DATE_KEY_29]
        self.assertEqual(a28["position_count"], 2)
        self.assertGreater(a28["distance_traveled_nm"], 0.0)
        self.assertEqual(a29["position_count"], 4)
        self.assertAlmostEqual(a29["moving_minutes"], 40.0)

        # Unaffected vessels are not rewritten, so even created_at is stable.
        self.assertEqual(self._daily(MMSI_B), before_b)
        self.assertEqual(self._daily(MMSI_C), before_c)

    def test_backfill_when_marker_is_missing(self) -> None:
        self._run()
        self.con.execute("DELETE FROM fact_daily_vessel_activity")
        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = 'daily_activity_v1'"
        )

        result = self._run()

        self.assertEqual(result["daily_activity_quality"]["status"], "PASS")
        self.assertEqual(self._count("fact_daily_vessel_activity"), 6)
        self.assertIsNotNone(self._marker("daily_activity_v1"))

    def test_full_refresh_rebuilds_phase8_tables(self) -> None:
        self._run()

        result = self._run(full_refresh=True)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["date_dim_quality"]["status"], "PASS")
        self.assertEqual(result["daily_activity_quality"]["status"], "PASS")
        self.assertEqual(self._count("dim_date"), 4)
        self.assertEqual(self._count("fact_daily_vessel_activity"), 6)

    # -- publish ----------------------------------------------------------- #

    def test_publish_includes_phase8_tables(self) -> None:
        self._run()

        serving_db = os.path.join(self.tmp, "serving.duckdb")
        serving_parquet = os.path.join(self.tmp, "serving")
        publish.publish(
            self.con,
            publish.MODE_BOTH,
            duckdb_path=serving_db,
            parquet_dir=serving_parquet,
        )

        self.assertIn("dim_date", publish.SERVING_TABLES)
        self.assertIn("fact_daily_vessel_activity", publish.SERVING_TABLES)

        serving = duckdb.connect(serving_db, read_only=True)
        try:
            self.assertEqual(
                int(
                    serving.execute(
                        "SELECT count(*) FROM dim_date"
                    ).fetchone()[0]
                ),
                self._count("dim_date"),
            )
            self.assertEqual(
                int(
                    serving.execute(
                        "SELECT count(*) FROM fact_daily_vessel_activity"
                    ).fetchone()[0]
                ),
                self._count("fact_daily_vessel_activity"),
            )
        finally:
            serving.close()

        self.assertTrue(
            os.path.exists(os.path.join(serving_parquet, "dim_date.parquet"))
        )
        self.assertTrue(
            os.path.exists(
                os.path.join(
                    serving_parquet, "fact_daily_vessel_activity.parquet"
                )
            )
        )

    # -- quality failures and validation ---------------------------------- #

    def test_quality_detects_corrupt_date_dimension(self) -> None:
        self._run()
        self.con.execute(
            "UPDATE dim_date SET month_name = 'Wrong' WHERE date_key = ?",
            [DATE_KEY_29],
        )
        quality = transform.validate_dim_date(self.con, DATE_START, DATE_END)
        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["calendar_mismatch"], 1)

        self.con.execute(
            "UPDATE dim_date SET month_name = 'February' WHERE date_key = ?",
            [DATE_KEY_29],
        )
        self.con.execute(
            "DELETE FROM dim_date WHERE date_key = ?", [DATE_KEY_29]
        )
        quality = transform.validate_dim_date(self.con, DATE_START, DATE_END)
        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["missing_days"], 1)

    def test_quality_detects_invalid_daily_row(self) -> None:
        self._run()
        self.con.execute(
            """
            UPDATE fact_daily_vessel_activity
            SET position_count = NULL
            WHERE mmsi = ? AND date_key = ?
            """,
            [str(MMSI_A), DATE_KEY_28],
        )
        quality = transform.validate_daily_vessel_activity(self.con)
        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["invalid_position_count"], 1)

    def test_quality_detects_duplicate_daily_grain(self) -> None:
        self._run()
        self.con.execute(
            """
            INSERT INTO fact_daily_vessel_activity
            SELECT * FROM fact_daily_vessel_activity
            WHERE mmsi = ? AND date_key = ?
            """,
            [str(MMSI_A), DATE_KEY_28],
        )
        quality = transform.validate_daily_vessel_activity(self.con)
        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["duplicate_grain"], 1)

    def test_quality_detects_orphan_date_key(self) -> None:
        self._run()
        self.con.execute(
            """
            UPDATE fact_daily_vessel_activity
            SET date_key = 20990101
            WHERE mmsi = ? AND date_key = ?
            """,
            [str(MMSI_A), DATE_KEY_28],
        )
        quality = transform.validate_daily_vessel_activity(self.con)
        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["orphan_date_keys"], 1)

    def test_invalid_date_range_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            transform.run_transform(
                self.con,
                date_dim_start=date(2024, 3, 2),
                date_dim_end=date(2024, 2, 28),
            )

        with mock.patch.dict(
            os.environ, {"AIS_DATE_DIM_START": "not-a-date"}
        ):
            with self.assertRaises(ValueError):
                transform._date_thresholds()

    def test_empty_database_still_builds_date_dimension(self) -> None:
        empty_path = os.path.join(self.tmp, "empty.duckdb")
        empty = duckdb.connect(empty_path)
        try:
            result = transform.run_transform(
                empty,
                date_dim_start=DATE_START,
                date_dim_end=DATE_END,
            )
            self.assertEqual(result["status"], "no_bronze")
            self.assertEqual(result["date_dim_quality"]["status"], "PASS")
            self.assertEqual(result["daily_activity_quality"]["status"], "WARN")
            self.assertEqual(
                int(
                    empty.execute("SELECT count(*) FROM dim_date").fetchone()[0]
                ),
                4,
            )
        finally:
            empty.close()


if __name__ == "__main__":
    unittest.main()
