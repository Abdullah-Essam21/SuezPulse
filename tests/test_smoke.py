"""Offline smoke tests for the AIS pipeline.

Everything here runs against throw-away DuckDB files in a temporary directory;
the live warehouse under ``data/`` is never opened. Run with::

    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from datetime import datetime

import duckdb

# Allow running from the project root without installing the package.
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import ingest  # noqa: E402
import publish  # noqa: E402
import transform  # noqa: E402

POSITION_TS = datetime(2024, 5, 20, 9, 21, 31)
STATIC_TS = datetime(2024, 5, 20, 9, 21, 35)
MMSI = 123456789

POSITION_PAYLOAD = {
    "MessageType": "PositionReport",
    "MetaData": {
        "MMSI": MMSI,
        "MMSI_String": str(MMSI),
        "ShipName": "SMOKE TEST",
        "latitude": 1.30,
        "longitude": 103.80,
        "time_utc": "2024-05-20 09:21:31.000000000 +0000 UTC",
    },
    "Message": {
        "PositionReport": {
            "UserID": MMSI,
            "MessageID": 1,
            "Latitude": 1.30,
            "Longitude": 103.80,
            "Sog": 12.3,
            "Cog": 90.0,
            "TrueHeading": 90,
            "NavigationalStatus": 0,
            "RateOfTurn": 0,
            "PositionAccuracy": True,
            "Raim": False,
        }
    },
}

STATIC_PAYLOAD = {
    "MessageType": "ShipStaticData",
    "MetaData": {
        "MMSI": MMSI,
        "MMSI_String": str(MMSI),
        "ShipName": "SMOKE TEST",
        "latitude": 1.30,
        "longitude": 103.80,
        "time_utc": "2024-05-20 09:21:35.000000000 +0000 UTC",
    },
    "Message": {
        "ShipStaticData": {
            "UserID": MMSI,
            "ImoNumber": 9876543,
            "Name": "SMOKE TEST",
            "CallSign": "SMK123",
            "Type": 70,
            "Dimension": {"A": 100, "B": 20, "C": 8, "D": 7},
            "MaximumStaticDraught": 9.5,
            "Destination": "SINGAPORE",
            "Eta": {"Month": 5, "Day": 21, "Hour": 6, "Minute": 0},
        }
    },
}


class PipelineSmokeTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_smoke_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "smoke.duckdb")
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
        self._insert(POSITION_TS, "PositionReport", POSITION_PAYLOAD)
        self._insert(STATIC_TS, "ShipStaticData", STATIC_PAYLOAD)

    def _insert(self, received_at: datetime, message_type: str, payload: dict) -> None:
        self.con.execute(
            "INSERT INTO raw_ais_stream (received_at, message_type, raw_json) "
            "VALUES (?, ?, ?::JSON)",
            [received_at, message_type, json.dumps(payload)],
        )

    def _count(self, table: str) -> int:
        return self.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]

    # -- Bronze ------------------------------------------------------------ #

    def test_bronze_schema_is_created(self) -> None:
        path = os.path.join(self.tmp, "bronze_only.duckdb")
        writer = ingest.DuckDBWriter(path)
        writer.open()
        writer.close()

        con = duckdb.connect(path, read_only=True)
        try:
            columns = [
                row[0] for row in con.execute("DESCRIBE raw_ais_stream").fetchall()
            ]
            self.assertEqual(columns, ["received_at", "message_type", "raw_json"])
        finally:
            con.close()

    # -- Transform --------------------------------------------------------- #

    def test_transform_builds_silver_and_gold(self) -> None:
        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(self._count("silver_position_reports"), 1)
        self.assertEqual(self._count("silver_ship_static"), 1)
        self.assertEqual(self._count("dim_vessel"), 1)
        self.assertEqual(self._count("fact_position_reports"), 1)

        name, imo = self.con.execute(
            "SELECT vessel_name, imo FROM dim_vessel WHERE mmsi = ?", [str(MMSI)]
        ).fetchone()
        self.assertEqual(name, "SMOKE TEST")
        self.assertEqual(imo, 9876543)

    def test_transform_is_idempotent(self) -> None:
        transform.run_transform(self.con)
        transform.run_transform(self.con)

        self.assertEqual(self._count("silver_position_reports"), 1)
        self.assertEqual(self._count("silver_ship_static"), 1)
        self.assertEqual(self._count("dim_vessel"), 1)
        self.assertEqual(self._count("fact_position_reports"), 1)

    def test_watermark_is_clamped_when_bronze_is_behind(self) -> None:
        transform.run_transform(self.con)

        future = datetime(2030, 1, 1)
        self.con.execute(
            "UPDATE transform_state SET last_received_at = ? WHERE pipeline = ?",
            [future, transform.PIPELINE_NAME],
        )

        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["from_ts"], future)
        self.assertEqual(result["to_ts"], future)
        # No new facts should be produced from an empty window.
        self.assertEqual(self._count("fact_position_reports"), 1)

    def test_transform_creates_schema_without_bronze(self) -> None:
        empty_path = os.path.join(self.tmp, "empty.duckdb")
        con = duckdb.connect(empty_path)
        try:
            result = transform.run_transform(con)
            self.assertEqual(result["status"], "no_bronze")
            self.assertTrue(transform.table_exists(con, "dim_vessel"))
        finally:
            con.close()

    # -- Publish ----------------------------------------------------------- #

    def test_publish_duckdb_mode(self) -> None:
        transform.run_transform(self.con)
        target = os.path.join(self.tmp, "serving.duckdb")

        returned = publish.publish(
            self.con,
            publish.MODE_DUCKDB,
            duckdb_path=target,
            parquet_dir=os.path.join(self.tmp, "unused_parquet"),
        )

        self.assertEqual(returned, os.path.abspath(target))
        self.assertTrue(os.path.exists(target))

        reader = duckdb.connect(target, read_only=True)
        try:
            self.assertEqual(
                reader.execute("SELECT count(*) FROM fact_position_reports").fetchone()[0],
                1,
            )
        finally:
            reader.close()

    def test_publish_parquet_mode(self) -> None:
        transform.run_transform(self.con)
        target = os.path.join(self.tmp, "parquet")

        returned = publish.publish(
            self.con,
            publish.MODE_PARQUET,
            duckdb_path=os.path.join(self.tmp, "unused.duckdb"),
            parquet_dir=target,
        )

        self.assertEqual(returned, os.path.abspath(target))
        for table in publish.SERVING_TABLES:
            self.assertTrue(
                os.path.exists(os.path.join(target, f"{table}.parquet")),
                f"missing Parquet for {table}",
            )

    def test_publish_both_mode(self) -> None:
        transform.run_transform(self.con)
        db_target = os.path.join(self.tmp, "both.duckdb")
        pq_target = os.path.join(self.tmp, "both_parquet")

        returned = publish.publish(
            self.con,
            publish.MODE_BOTH,
            duckdb_path=db_target,
            parquet_dir=pq_target,
        )

        self.assertEqual(returned, os.path.abspath(db_target))
        self.assertTrue(os.path.exists(db_target))
        for table in publish.SERVING_TABLES:
            self.assertTrue(os.path.exists(os.path.join(pq_target, f"{table}.parquet")))

    def test_publish_none_mode_is_disabled(self) -> None:
        self.assertIsNone(publish.publish(self.con, publish.MODE_NONE))


if __name__ == "__main__":
    unittest.main(verbosity=2)
