"""Offline tests for the Phase 7 port proximity and port-call detection.

Every test runs against a throw-away DuckDB file with a minimal Bronze fixture
and a small ``silver_ports`` reference, so the live warehouse under ``data/``
is never touched.  Run with::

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
MMSI_C = 333000333
MMSI_D = 444000444
MMSI_E = 555000555

RADIUS = 3.0
DWELL = 10.0


class PortCallTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_port_calls_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "port_calls.duckdb")
        self.con = duckdb.connect(self.db_path)
        self._create_bronze()
        self._create_silver_ports()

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
        self,
        code: str,
        name: str,
        latitude: float,
        longitude: float,
        *,
        country_code: str = "SG",
        zone_code: str | None = None,
        loaded_at: str = "2026-01-01 00:00:00",
    ) -> None:
        self.con.execute(
            """
            INSERT INTO silver_ports
                (port_code, port_name, country_code, zone_code,
                 latitude, longitude, source, source_version, source_file,
                 loaded_at)
            VALUES (?, ?, ?, ?, ?, ?, 'upply', 'v1', 'test.csv', ?)
            """,
            [
                code,
                name,
                country_code,
                zone_code,
                latitude,
                longitude,
                loaded_at,
            ],
        )

    def _insert_position(
        self,
        ts_utc: datetime,
        latitude: float,
        longitude: float,
        speed_over_ground: float | None = 0.0,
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

    def _run(
        self,
        *,
        radius: float = RADIUS,
        dwell: float = DWELL,
        area: float = 5.0,
        destination_radius: float = 15.0,
        full_refresh: bool = False,
    ) -> dict:
        return transform.run_transform(
            self.con,
            full_refresh=full_refresh,
            port_detection_radius_nm=radius,
            min_port_dwell_minutes=dwell,
            port_area_radius_nm=area,
            destination_match_radius_nm=destination_radius,
        )

    def _port_key(self, code: str) -> int:
        return int(
            self.con.execute(
                "SELECT port_key FROM dim_port WHERE port_code = ?", [code]
            ).fetchone()[0]
        )

    def _observations(self) -> list[dict]:
        cursor = self.con.execute(
            """
            SELECT report_id, mmsi, timestamp_utc, latitude, longitude,
                   port_key, distance_to_port_nm, within_port_radius
            FROM fact_position_reports
            ORDER BY mmsi, timestamp_utc, report_id
            """
        )
        columns = [description[0] for description in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]

    def _calls(self, mmsi: int | None = None) -> list[dict]:
        where = "" if mmsi is None else "WHERE mmsi = ?"
        params = [] if mmsi is None else [str(mmsi)]
        cursor = self.con.execute(
            f"""
            SELECT port_call_key, mmsi, port_key, arrival_timestamp,
                   departure_timestamp, duration_minutes,
                   arrival_latitude, arrival_longitude,
                   departure_latitude, departure_longitude,
                   minimum_distance_to_port_nm, positions_inside_port,
                   average_speed_knots, maximum_speed_knots,
                   detection_method, confidence_level, is_open,
                   destination_match_status, created_at
            FROM fact_port_calls
            {where}
            ORDER BY mmsi, arrival_timestamp, port_call_key
            """,
            params,
        )
        columns = [description[0] for description in cursor.description]
        return [dict(zip(columns, row)) for row in cursor.fetchall()]

    def _count(self, table: str) -> int:
        return int(self.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])

    def _insert_voyage_destination(
        self, mmsi: int, destination: str | None, reported_at: datetime
    ) -> None:
        self.con.execute(
            """
            INSERT INTO fact_voyage_updates
                (voyage_id, mmsi, reported_at, destination)
            VALUES (nextval('seq_fact_voyage_updates'), ?, ?, ?)
            """,
            [str(mmsi), reported_at, destination],
        )

    # -- proximity observations -------------------------------------------- #

    def test_port_observations_assign_nearest_port(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_port("TSTPB", "Test Port B", 2.0, 104.0)

        self._insert_position(T0, 1.001, 103.001)
        self._insert_position(T0 + timedelta(minutes=10), 2.001, 104.001)
        self._insert_position(T0 + timedelta(minutes=20), 5.0, 5.0)

        result = self._run()

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["port_proximity_quality"]["status"], "PASS")
        self.assertEqual(result["port_proximity_quality"]["matched_rows"], 2)
        self.assertEqual(result["port_proximity_quality"]["unmatched_rows"], 1)

        rows = self._observations()
        key_a = self._port_key("TSTPA")
        key_b = self._port_key("TSTPB")

        self.assertEqual(rows[0]["port_key"], key_a)
        self.assertTrue(rows[0]["within_port_radius"])
        self.assertLess(rows[0]["distance_to_port_nm"], RADIUS)

        self.assertEqual(rows[1]["port_key"], key_b)
        self.assertTrue(rows[1]["within_port_radius"])
        self.assertLess(rows[1]["distance_to_port_nm"], RADIUS)

        self.assertIsNone(rows[2]["port_key"])
        self.assertIsNone(rows[2]["distance_to_port_nm"])
        self.assertFalse(rows[2]["within_port_radius"])

    def test_nearest_port_wins_with_deterministic_tie_break(self) -> None:
        # Two ports exactly the same distance from the fact: the lower
        # port_key must win so the result is stable across runs.
        self._insert_port("TSTPA", "Test Port A", 1.0, 102.9)
        self._insert_port("TSTPB", "Test Port B", 1.0, 103.1)
        self._insert_position(T0, 1.0, 103.0)

        result = self._run(radius=10.0)

        self.assertEqual(result["port_proximity_quality"]["status"], "PASS")
        row = self._observations()[0]
        key_a = self._port_key("TSTPA")
        key_b = self._port_key("TSTPB")
        self.assertEqual(row["port_key"], min(key_a, key_b))
        self.assertAlmostEqual(row["distance_to_port_nm"], 6.0, delta=0.2)

    def test_radius_change_recomputes_observations(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        # ~2.4 nm east of the port.
        self._insert_position(T0, 1.0, 103.04)

        first = self._run(radius=1.0)
        self.assertEqual(first["port_proximity_quality"]["status"], "PASS")
        row = self._observations()[0]
        self.assertFalse(row["within_port_radius"])
        self.assertIsNone(row["port_key"])

        second = self._run(radius=5.0)
        self.assertEqual(second["port_proximity_quality"]["status"], "PASS")
        row = self._observations()[0]
        self.assertTrue(row["within_port_radius"])
        self.assertEqual(row["port_key"], self._port_key("TSTPA"))
        self.assertAlmostEqual(row["distance_to_port_nm"], 2.4, delta=0.2)

    # -- call detection ----------------------------------------------------- #

    def test_port_call_requires_minimum_dwell(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)

        # Vessel A: 5 minutes inside, then outside.
        self._insert_position(T0, 1.0, 103.0, mmsi=MMSI_A)
        self._insert_position(
            T0 + timedelta(minutes=5), 1.0, 103.0, mmsi=MMSI_A
        )
        self._insert_position(
            T0 + timedelta(minutes=10), 1.5, 103.5, 10.0, mmsi=MMSI_A
        )

        # Vessel B: 15 minutes inside, then outside.
        self._insert_position(T0, 1.0, 103.0, mmsi=MMSI_B)
        self._insert_position(
            T0 + timedelta(minutes=15), 1.0, 103.0, mmsi=MMSI_B
        )
        self._insert_position(
            T0 + timedelta(minutes=30), 1.5, 103.5, 10.0, mmsi=MMSI_B
        )

        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["mmsi"], str(MMSI_B))
        self.assertEqual(calls[0]["duration_minutes"], 15.0)

    def test_port_call_metrics_and_departure(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=5), 1.0, 103.0, 1.0)
        self._insert_position(T0 + timedelta(minutes=15), 1.0, 103.0, 2.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.5, 103.5, 10.0)

        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 1)
        call = calls[0]
        self.assertEqual(call["port_key"], self._port_key("TSTPA"))
        self.assertEqual(call["arrival_timestamp"], T0)
        self.assertEqual(call["departure_timestamp"], T0 + timedelta(minutes=15))
        self.assertEqual(call["duration_minutes"], 15.0)
        self.assertEqual(call["positions_inside_port"], 3)
        self.assertAlmostEqual(call["minimum_distance_to_port_nm"], 0.0, places=6)
        self.assertAlmostEqual(call["average_speed_knots"], 1.0, places=6)
        self.assertAlmostEqual(call["maximum_speed_knots"], 2.0, places=6)
        self.assertEqual(call["confidence_level"], "HIGH")
        self.assertFalse(call["is_open"])
        self.assertEqual(call["detection_method"], "RADIUS_DWELL")

    def test_open_call_is_flagged(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 0.5)

        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 1)
        call = calls[0]
        self.assertTrue(call["is_open"])
        self.assertEqual(call["arrival_timestamp"], T0)
        self.assertEqual(
            call["departure_timestamp"], T0 + timedelta(minutes=10)
        )
        self.assertEqual(call["duration_minutes"], 10.0)
        self.assertEqual(call["positions_inside_port"], 2)
        self.assertEqual(call["confidence_level"], "MEDIUM")

    def test_outside_observation_splits_calls(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.5, 103.5, 10.0)
        self._insert_position(T0 + timedelta(minutes=30), 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=40), 1.0, 103.0, 0.0)

        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 2)
        self.assertFalse(calls[0]["is_open"])
        self.assertEqual(
            calls[0]["departure_timestamp"], T0 + timedelta(minutes=10)
        )
        self.assertTrue(calls[1]["is_open"])
        self.assertEqual(
            calls[1]["arrival_timestamp"], T0 + timedelta(minutes=30)
        )

    def test_port_change_splits_calls(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_port("TSTPB", "Test Port B", 1.0, 103.1)

        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.0, 103.1, 0.0)
        self._insert_position(T0 + timedelta(minutes=30), 1.0, 103.1, 0.0)

        result = self._run(radius=10.0)

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0]["port_key"], self._port_key("TSTPA"))
        self.assertEqual(calls[1]["port_key"], self._port_key("TSTPB"))

    def test_confidence_levels(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)

        # HIGH: three observations, slow.
        for minute in (0, 10, 20):
            self._insert_position(
                T0 + timedelta(minutes=minute), 1.0, 103.0, 0.5, mmsi=MMSI_A
            )
        self._insert_position(
            T0 + timedelta(minutes=30), 1.5, 103.5, 10.0, mmsi=MMSI_A
        )

        # MEDIUM: two observations, slow.
        for minute in (0, 10):
            self._insert_position(
                T0 + timedelta(minutes=minute), 1.0, 103.0, 0.5, mmsi=MMSI_B
            )
        self._insert_position(
            T0 + timedelta(minutes=20), 1.5, 103.5, 10.0, mmsi=MMSI_B
        )

        # LOW: a single observation (only possible with a zero dwell).
        self._insert_position(T0, 1.0, 103.0, 0.5, mmsi=MMSI_C)
        self._insert_position(
            T0 + timedelta(minutes=10), 1.5, 103.5, 10.0, mmsi=MMSI_C
        )

        result = self._run(dwell=0.0)

        self.assertEqual(result["port_call_quality"]["status"], "WARN")
        self.assertEqual(result["port_call_quality"]["single_position_calls"], 1)
        calls = {call["mmsi"]: call for call in self._calls()}
        self.assertEqual(calls[str(MMSI_A)]["confidence_level"], "HIGH")
        self.assertEqual(calls[str(MMSI_B)]["confidence_level"], "MEDIUM")
        self.assertEqual(calls[str(MMSI_C)]["confidence_level"], "LOW")

    # -- destination validation -------------------------------------------- #

    def test_destination_match_status(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)

        for mmsi in (MMSI_A, MMSI_B, MMSI_C, MMSI_D, MMSI_E):
            self._insert_position(T0, 1.0, 103.0, 0.0, mmsi=mmsi)
            self._insert_position(
                T0 + timedelta(minutes=10), 1.0, 103.0, 0.0, mmsi=mmsi
            )

        self._run()

        reported = T0 - timedelta(hours=1)
        self._insert_voyage_destination(MMSI_A, "TSTPA", reported)
        self._insert_voyage_destination(MMSI_B, "ZZZZZ", reported)
        # MMSI_C intentionally has no destination row.
        self._insert_voyage_destination(MMSI_D, "!!!", reported)
        # MMSI_E has a voyage row whose destination is NULL: the latest row
        # wins, so this is MISSING rather than an older value.
        self._insert_voyage_destination(MMSI_E, None, reported)

        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.PORT_CALLS_MARKER],
        )
        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = {call["mmsi"]: call for call in self._calls()}
        self.assertEqual(calls[str(MMSI_A)]["destination_match_status"], "MATCHED")
        self.assertEqual(
            calls[str(MMSI_B)]["destination_match_status"], "UNMATCHED"
        )
        self.assertEqual(calls[str(MMSI_C)]["destination_match_status"], "MISSING")
        self.assertEqual(
            calls[str(MMSI_D)]["destination_match_status"], "INVALID_FORMAT"
        )
        self.assertEqual(calls[str(MMSI_E)]["destination_match_status"], "MISSING")

    def test_broad_destination_matches_terminal_in_same_country(self) -> None:
        # A vessel reports the broad Singapore code while berthed at Tanjong
        # Pagar.  Resolution plus the same-country radius must make this
        # MATCHED, not UNMATCHED.
        self._insert_port("SGSIN", "Singapore", 1.283333, 103.85)
        self._insert_port("SGTPG", "Tanjong Pagar", 1.266667, 103.85)

        for mmsi in (MMSI_A, MMSI_B, MMSI_C):
            self._insert_position(
                T0, 1.266667, 103.85, 0.0, mmsi=mmsi
            )
            self._insert_position(
                T0 + timedelta(minutes=10), 1.266667, 103.85, 0.0, mmsi=mmsi
            )

        self._run()

        reported = T0 - timedelta(hours=1)
        self._insert_voyage_destination(MMSI_A, "SGSIN", reported)
        self._insert_voyage_destination(MMSI_B, "SGSIN PEBGB", reported)
        self._insert_voyage_destination(MMSI_C, "SINGAPORE", reported)

        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.PORT_CALLS_MARKER],
        )
        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = {call["mmsi"]: call for call in self._calls()}
        for mmsi in (MMSI_A, MMSI_B, MMSI_C):
            call = calls[str(mmsi)]
            self.assertEqual(call["port_key"], self._port_key("SGTPG"))
            self.assertEqual(
                call["destination_match_status"], "MATCHED", msg=str(mmsi)
            )

    def test_broad_destination_does_not_match_across_border(self) -> None:
        # Same distance fallback, different country: the country guard must
        # keep this UNMATCHED.
        self._insert_port("SGSIN", "Singapore", 1.283333, 103.85)
        self._insert_port(
            "MYTST", "Test Malaysia", 1.283333, 103.95, country_code="MY"
        )

        self._insert_position(T0, 1.283333, 103.95, 0.0)
        self._insert_position(
            T0 + timedelta(minutes=10), 1.283333, 103.95, 0.0
        )
        self._run()

        self._insert_voyage_destination(
            MMSI_A, "SGSIN", T0 - timedelta(hours=1)
        )
        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.PORT_CALLS_MARKER],
        )
        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["port_key"], self._port_key("MYTST"))
        self.assertEqual(calls[0]["destination_match_status"], "UNMATCHED")

    def test_destination_zone_alone_does_not_match_across_distance(self) -> None:
        # Upply zone_code is a broad region (AS-SIN spans 13 countries), not a
        # local port area.  A shared zone must not link two distant ports.
        self._insert_port(
            "TSTPA", "Test Port A", 1.0, 103.0, zone_code="AS-TST"
        )
        self._insert_port(
            "TSTPB", "Test Port B", 2.0, 104.0, zone_code="AS-TST"
        )

        self._insert_position(T0, 2.0, 104.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 2.0, 104.0, 0.0)
        self._run()

        self._insert_voyage_destination(
            MMSI_A, "TSTPA", T0 - timedelta(hours=1)
        )
        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.PORT_CALLS_MARKER],
        )
        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["port_key"], self._port_key("TSTPB"))
        self.assertEqual(calls[0]["destination_match_status"], "UNMATCHED")

    def test_zero_destination_radius_disables_distance_fallback(self) -> None:
        self._insert_port("SGSIN", "Singapore", 1.283333, 103.85)
        self._insert_port("SGTPG", "Tanjong Pagar", 1.266667, 103.85)

        self._insert_position(T0, 1.266667, 103.85, 0.0)
        self._insert_position(
            T0 + timedelta(minutes=10), 1.266667, 103.85, 0.0
        )
        self._run()

        self._insert_voyage_destination(
            MMSI_A, "SGSIN", T0 - timedelta(hours=1)
        )
        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.PORT_CALLS_MARKER],
        )
        first = self._run(destination_radius=0.0)
        self.assertEqual(first["port_call_quality"]["status"], "PASS")
        self.assertEqual(
            self._calls()[0]["destination_match_status"], "UNMATCHED"
        )

        second = self._run(destination_radius=15.0)
        self.assertEqual(second["port_call_quality"]["status"], "PASS")
        self.assertEqual(
            self._calls()[0]["destination_match_status"], "MATCHED"
        )

    # -- dense port-area merging ------------------------------------------- #

    def test_contiguous_terminal_jitter_merges_into_one_call(self) -> None:
        # Two terminals ~1.2 nm apart.  The nearest port alternates while the
        # vessel stays in the same port area; this must be one visit with
        # metrics recomputed from the underlying observations.
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_port("TSTPB", "Test Port B", 1.0, 103.02)

        for minute, longitude in (
            (0, 103.0),
            (5, 103.02),
            (10, 103.0),
            (15, 103.02),
            (20, 103.0),
        ):
            self._insert_position(
                T0 + timedelta(minutes=minute), 1.0, longitude, 0.0
            )
        self._insert_position(
            T0 + timedelta(minutes=25), 1.0, 103.1, 10.0
        )

        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 1)
        call = calls[0]
        self.assertEqual(call["port_key"], self._port_key("TSTPA"))
        self.assertEqual(call["arrival_timestamp"], T0)
        self.assertEqual(
            call["departure_timestamp"], T0 + timedelta(minutes=20)
        )
        self.assertEqual(call["duration_minutes"], 20.0)
        self.assertEqual(call["positions_inside_port"], 5)
        self.assertAlmostEqual(
            call["minimum_distance_to_port_nm"], 0.0, places=6
        )
        self.assertAlmostEqual(call["average_speed_knots"], 0.0, places=6)
        self.assertAlmostEqual(call["maximum_speed_knots"], 0.0, places=6)
        self.assertEqual(call["confidence_level"], "HIGH")
        self.assertFalse(call["is_open"])

    def test_outside_observation_prevents_jitter_merge(self) -> None:
        # A real departure (an observation outside every radius) splits the
        # two jitter runs; they must not be merged across the gap.
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_port("TSTPB", "Test Port B", 1.0, 103.02)

        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=5), 1.0, 103.02, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.1, 10.0)
        self._insert_position(T0 + timedelta(minutes=15), 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.0, 103.02, 0.0)

        result = self._run(dwell=0.0)

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 2)
        self.assertEqual(
            calls[0]["departure_timestamp"], T0 + timedelta(minutes=5)
        )
        self.assertEqual(
            calls[1]["arrival_timestamp"], T0 + timedelta(minutes=15)
        )

    def test_area_radius_change_rebuilds_and_merges(self) -> None:
        # The two ports are ~6 nm apart: outside the default 5 nm area, inside
        # a 10 nm area.  Changing the area radius must rebuild the calls.
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_port("TSTPB", "Test Port B", 1.0, 103.1)

        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.0, 103.1, 0.0)
        self._insert_position(T0 + timedelta(minutes=30), 1.0, 103.1, 0.0)
        self._insert_position(T0 + timedelta(minutes=40), 1.0, 103.2, 10.0)

        first = self._run(dwell=0.0, area=5.0)
        self.assertEqual(first["port_call_quality"]["status"], "PASS")
        self.assertEqual(len(self._calls()), 2)

        second = self._run(dwell=0.0, area=10.0)
        self.assertEqual(second["port_call_quality"]["status"], "PASS")
        calls = self._calls()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["positions_inside_port"], 4)
        self.assertEqual(calls[0]["arrival_timestamp"], T0)
        self.assertEqual(
            calls[0]["departure_timestamp"], T0 + timedelta(minutes=30)
        )

    # -- incremental behaviour --------------------------------------------- #

    def test_open_run_below_minimum_dwell_is_not_a_call(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)

        # A single observation inside the radius is an open run with an
        # observed dwell of zero, so it must not become a call.
        self._insert_position(T0, 1.0, 103.0, 0.0, mmsi=MMSI_A)

        result = self._run()

        self.assertEqual(result["port_proximity_quality"]["status"], "PASS")
        self.assertEqual(result["port_proximity_quality"]["matched_rows"], 1)
        self.assertEqual(result["port_call_quality"]["status"], "WARN")
        self.assertEqual(self._calls(), [])

    def test_incremental_rebuilds_only_affected_vessel(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)

        for mmsi in (MMSI_A, MMSI_B):
            self._insert_position(T0, 1.0, 103.0, 0.0, mmsi=mmsi)
            self._insert_position(
                T0 + timedelta(minutes=10), 1.0, 103.0, 0.0, mmsi=mmsi
            )
            self._insert_position(
                T0 + timedelta(minutes=20), 1.5, 103.5, 10.0, mmsi=mmsi
            )

        self._run()
        before_a = self._calls(MMSI_A)
        before_b = self._calls(MMSI_B)
        self.assertEqual(len(before_a), 1)
        self.assertEqual(len(before_b), 1)
        key_a = before_a[0]["port_call_key"]
        key_b = before_b[0]["port_call_key"]

        # Two new observations for vessel A only: a second visit that lasts
        # the minimum dwell and is still open at the end of the data.
        self._insert_position(
            T0 + timedelta(minutes=30), 1.0, 103.0, 0.0, mmsi=MMSI_A
        )
        self._insert_position(
            T0 + timedelta(minutes=40), 1.0, 103.0, 0.0, mmsi=MMSI_A
        )
        self._run()

        after_a = self._calls(MMSI_A)
        after_b = self._calls(MMSI_B)

        # Vessel A's whole history is rebuilt: the closed call is re-created
        # with a new key and the second visit opens a new call.
        self.assertEqual(len(after_a), 2)
        self.assertNotEqual(after_a[0]["port_call_key"], key_a)
        self.assertFalse(after_a[0]["is_open"])
        self.assertTrue(after_a[1]["is_open"])
        self.assertEqual(
            after_a[1]["arrival_timestamp"], T0 + timedelta(minutes=30)
        )
        self.assertEqual(
            after_a[1]["departure_timestamp"], T0 + timedelta(minutes=40)
        )

        # Vessel B was out of scope, so its call and key are untouched.
        self.assertEqual(len(after_b), 1)
        self.assertEqual(after_b[0]["port_call_key"], key_b)

    def test_rerun_without_new_data_is_idempotent(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 0.0)

        self._run()
        before = self._calls()
        self._run()
        after = self._calls()

        self.assertEqual(len(after), len(before))
        self.assertEqual(
            [call["port_call_key"] for call in after],
            [call["port_call_key"] for call in before],
        )

    def test_backfill_restores_calls_after_marker_removed(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 0.0)

        self._run()
        self.assertEqual(len(self._calls()), 1)

        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.PORT_CALLS_MARKER],
        )
        result = self._run()

        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        self.assertEqual(len(self._calls()), 1)

    # -- reference freshness (hardening Phase 4) --------------------------- #

    def test_port_reference_signature_tracks_content_not_timestamp(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._run()

        before = transform._port_reference_signature(self.con)
        self.assertIsNotNone(before)

        # A timestamp-only change must not invalidate the markers.
        self.con.execute(
            "UPDATE dim_port SET source_loaded_at = TIMESTAMP '2030-01-01 00:00:00'"
        )
        self.assertEqual(transform._port_reference_signature(self.con), before)

        # A business-attribute change must, even with the timestamp untouched.
        self.con.execute("UPDATE dim_port SET port_name = 'Renamed Port'")
        self.assertNotEqual(transform._port_reference_signature(self.con), before)

    def test_port_reference_signature_is_none_without_dim_port(self) -> None:
        self.con.execute("DROP TABLE IF EXISTS dim_port")
        self.assertIsNone(transform._port_reference_signature(self.con))

    def test_port_content_change_re_enriches_without_timestamp_change(self) -> None:
        """A reload that moves a port must invalidate the Phase 7 markers.

        ``loaded_at`` deliberately stays the same.  The old timestamp-only
        marker would miss this; the content signature must rebuild proximity
        and calls so the vessel is no longer reported at the moved port.
        """
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 0.0)

        self._run()
        self.assertEqual(len(self._calls()), 1)
        timestamp_before = self.con.execute(
            "SELECT max(source_loaded_at) FROM dim_port"
        ).fetchone()[0]

        # Move the port far away, leaving loaded_at untouched.
        self.con.execute(
            """
            UPDATE silver_ports
            SET latitude = 5.0, longitude = 105.0
            WHERE port_code = 'TSTPA'
            """
        )
        result = self._run()

        timestamp_after = self.con.execute(
            "SELECT max(source_loaded_at) FROM dim_port"
        ).fetchone()[0]
        self.assertEqual(timestamp_before, timestamp_after)
        self.assertEqual(len(self._calls()), 0)
        self.assertEqual(result["port_call_quality"]["rows"], 0)
        self.assertNotEqual(result["port_call_quality"]["status"], "FAIL")

    # -- quality and publishing -------------------------------------------- #

    def test_quality_flags_overlapping_calls(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=15), 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=20), 1.5, 103.5, 10.0)
        self._run()

        first = self._calls()[0]
        self.con.execute(
            """
            INSERT INTO fact_port_calls (
                port_call_key, mmsi, port_key,
                arrival_timestamp, departure_timestamp, duration_minutes,
                arrival_latitude, arrival_longitude,
                departure_latitude, departure_longitude,
                minimum_distance_to_port_nm, positions_inside_port,
                average_speed_knots, maximum_speed_knots,
                detection_method, confidence_level, is_open,
                destination_match_status, created_at
            )
            VALUES (
                nextval('seq_fact_port_calls'), ?, ?, ?, ?, 5.0,
                1.0, 103.0, 1.0, 103.0, 0.0, 1, 0.0, 0.0,
                'RADIUS_DWELL', 'LOW', FALSE, 'MISSING',
                CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)
            )
            """,
            [
                first["mmsi"],
                first["port_key"],
                T0 + timedelta(minutes=10),
                T0 + timedelta(minutes=15),
            ],
        )

        quality = transform.validate_port_calls(self.con, RADIUS)
        self.assertEqual(quality["status"], "FAIL")
        self.assertGreaterEqual(quality["overlapping_calls"], 1)

    def test_publish_includes_port_calls(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 0.0)
        self._run()

        serving_db = os.path.join(self.tmp, "serving.duckdb")
        serving_parquet = os.path.join(self.tmp, "serving")
        publish.publish(
            self.con,
            publish.MODE_BOTH,
            duckdb_path=serving_db,
            parquet_dir=serving_parquet,
        )

        self.assertIn("fact_port_calls", publish.SERVING_TABLES)
        serving = duckdb.connect(serving_db, read_only=True)
        try:
            self.assertEqual(
                int(
                    serving.execute(
                        "SELECT count(*) FROM fact_port_calls"
                    ).fetchone()[0]
                ),
                self._count("fact_port_calls"),
            )
        finally:
            serving.close()
        self.assertTrue(
            os.path.exists(
                os.path.join(serving_parquet, "fact_port_calls.parquet")
            )
        )

    def test_full_refresh_rebuilds_port_calls(self) -> None:
        self._insert_port("TSTPA", "Test Port A", 1.0, 103.0)
        self._insert_position(T0, 1.0, 103.0, 0.0)
        self._insert_position(T0 + timedelta(minutes=10), 1.0, 103.0, 0.0)

        result = self._run(full_refresh=True)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["port_call_quality"]["status"], "PASS")
        self.assertEqual(len(self._calls()), 1)

    def test_invalid_thresholds_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            transform.run_transform(self.con, port_detection_radius_nm=0.0)
        with self.assertRaises(ValueError):
            transform.run_transform(self.con, min_port_dwell_minutes=-1.0)
        with self.assertRaises(ValueError):
            transform.run_transform(self.con, port_area_radius_nm=0.0)
        with self.assertRaises(ValueError):
            transform.run_transform(
                self.con, destination_match_radius_nm=-1.0
            )


if __name__ == "__main__":
    unittest.main()
