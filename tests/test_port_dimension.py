"""Offline tests for the Phase 2 Gold port dimension.

The tests use a throw-away DuckDB file and a minimal ``silver_ports`` fixture,
so they do not depend on the reference CSV/shapefile or the live warehouse.
Run with::

    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from datetime import datetime

import duckdb

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import publish  # noqa: E402
import transform  # noqa: E402


class PortDimensionTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_port_dim_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "port_dim.duckdb")
        self.con = duckdb.connect(self.db_path)
        self.con.execute(transform.read_sql(transform.SCHEMA_SQL))
        self._create_silver_ports()

    def tearDown(self) -> None:
        self.con.close()
        self._tmp.cleanup()

    # -- helpers ----------------------------------------------------------- #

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
        name: str | None,
        country: str | None,
        zone: str | None,
        lat: float,
        lon: float,
        source: str = "upply",
        version: str = "v1",
        loaded_at: str = "2026-01-01 00:00:00",
    ) -> None:
        self.con.execute(
            """
            INSERT INTO silver_ports
                (port_code, port_name, country_code, zone_code,
                 latitude, longitude, source, source_version, source_file, loaded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'test.csv', ?)
            """,
            [code, name, country, zone, lat, lon, source, version, loaded_at],
        )

    def _build(self) -> None:
        self.con.execute(transform.read_sql(transform.PORT_DIM_SQL))

    def _dim_rows(self) -> dict[str, dict]:
        cursor = self.con.execute(
            """
            SELECT port_key, port_code, port_name, country_code, zone_code,
                   latitude, longitude, source, source_version, source_loaded_at,
                   effective_from, effective_to, is_current
            FROM dim_port
            ORDER BY port_code
            """
        )
        columns = [description[0] for description in cursor.description]
        return {
            row[1]: dict(zip(columns, row)) for row in cursor.fetchall()
        }

    # -- build / normalization --------------------------------------------- #

    def test_builds_normalized_dimension(self) -> None:
        self._insert_port(
            " sgsin ", "  Singapore  ", "sg", "", 1.2833, 103.85,
            source="UNLOCODE", version="v1", loaded_at="2026-01-01 00:00:00",
        )
        self._insert_port(
            "MYPKG", "Port   Klang", "my", "Z1", 3.0, 101.4,
            source="upply", version="v2", loaded_at="2026-01-02 00:00:00",
        )
        self._insert_port(
            "BRRIO", "Rio de Janeiro", "br", None, -22.8833, -43.2333,
            source="upply", version="v2", loaded_at="2026-01-02 00:00:00",
        )

        self._build()

        rows = self._dim_rows()
        self.assertEqual(set(rows), {"SGSIN", "MYPKG", "BRRIO"})

        singapore = rows["SGSIN"]
        self.assertEqual(singapore["port_name"], "Singapore")
        self.assertEqual(singapore["country_code"], "SG")
        self.assertIsNone(singapore["zone_code"])
        self.assertEqual(singapore["source"], "unlocode")
        self.assertEqual(singapore["source_version"], "v1")
        self.assertEqual(
            singapore["source_loaded_at"], datetime(2026, 1, 1, 0, 0)
        )
        self.assertEqual(
            singapore["effective_from"], datetime(2026, 1, 1, 0, 0)
        )
        self.assertIsNone(singapore["effective_to"])
        self.assertTrue(singapore["is_current"])
        self.assertIsInstance(singapore["port_key"], int)

        klang = rows["MYPKG"]
        self.assertEqual(klang["port_name"], "Port Klang")
        self.assertEqual(klang["zone_code"], "Z1")
        self.assertEqual(klang["country_code"], "MY")

        rio = rows["BRRIO"]
        self.assertIsNone(rio["zone_code"])

        self.assertEqual(len({row["port_key"] for row in rows.values()}), 3)
        quality = transform.validate_dim_port(self.con)
        self.assertEqual(quality["status"], "PASS", quality["notes"])
        self.assertEqual(quality["rows"], 3)

    def test_keys_are_stable_and_updates_only_touch_changed_rows(self) -> None:
        self._insert_port("SGSIN", "Singapore", "SG", None, 1.28, 103.85)
        self._insert_port("MYPKG", "Port Klang", "MY", None, 3.0, 101.4)
        self._build()
        first = {code: row["port_key"] for code, row in self._dim_rows().items()}

        self._build()
        second = {code: row["port_key"] for code, row in self._dim_rows().items()}
        self.assertEqual(first, second)

        self.con.execute(
            """
            UPDATE silver_ports
            SET port_name = 'Port Klang New',
                loaded_at = '2026-02-01 00:00:00'
            WHERE port_code = 'MYPKG'
            """
        )
        self._build()
        after_update = self._dim_rows()
        self.assertEqual(after_update["MYPKG"]["port_key"], first["MYPKG"])
        self.assertEqual(after_update["MYPKG"]["port_name"], "Port Klang New")
        self.assertEqual(
            after_update["MYPKG"]["effective_from"],
            datetime(2026, 2, 1, 0, 0),
        )
        # The untouched port keeps its key and effective timestamp.
        self.assertEqual(after_update["SGSIN"]["port_key"], first["SGSIN"])
        self.assertEqual(
            after_update["SGSIN"]["effective_from"],
            datetime(2026, 1, 1, 0, 0),
        )

        self._insert_port(
            "CNSHA", "Shanghai", "CN", None, 31.2, 121.5,
            loaded_at="2026-02-02 00:00:00",
        )
        self._build()
        after_insert = self._dim_rows()
        self.assertEqual(after_insert["SGSIN"]["port_key"], first["SGSIN"])
        self.assertEqual(after_insert["MYPKG"]["port_key"], first["MYPKG"])
        self.assertNotIn(
            after_insert["CNSHA"]["port_key"],
            {first["SGSIN"], first["MYPKG"]},
        )

    def test_removed_ports_are_deleted_but_empty_source_is_safe(self) -> None:
        self._insert_port("SGSIN", "Singapore", "SG", None, 1.28, 103.85)
        self._insert_port("MYPKG", "Port Klang", "MY", None, 3.0, 101.4)
        self._insert_port("BRRIO", "Rio de Janeiro", "BR", None, -22.88, -43.23)
        self._build()
        self.assertEqual(len(self._dim_rows()), 3)

        self.con.execute("DELETE FROM silver_ports WHERE port_code = 'BRRIO'")
        self._build()
        self.assertEqual(set(self._dim_rows()), {"SGSIN", "MYPKG"})

        self.con.execute("DELETE FROM silver_ports WHERE port_code = 'MYPKG'")
        self._build()
        self.assertEqual(set(self._dim_rows()), {"SGSIN"})

        # An empty source must not wipe the dimension.
        self.con.execute("DELETE FROM silver_ports")
        self._build()
        self.assertEqual(set(self._dim_rows()), {"SGSIN"})

    # -- quality ----------------------------------------------------------- #

    def test_validate_warns_on_missing_name_and_bad_country(self) -> None:
        self._insert_port("SGSIN", None, "SG", None, 1.28, 103.85)
        self._insert_port("MYPKG", "Port Klang", "XYZ", None, 3.0, 101.4)

        self._build()
        quality = transform.validate_dim_port(self.con)

        self.assertEqual(quality["status"], "WARN")
        self.assertEqual(quality["rows"], 2)
        self.assertEqual(quality["missing_names"], 1)
        self.assertEqual(quality["invalid_countries"], 1)
        self.assertEqual(quality["duplicate_keys"], 0)
        self.assertEqual(quality["duplicate_codes"], 0)

    def test_validate_reports_empty_dimension_as_warning(self) -> None:
        quality = transform.validate_dim_port(self.con)
        self.assertEqual(quality["status"], "WARN")
        self.assertEqual(quality["rows"], 0)

    # -- transform integration --------------------------------------------- #

    def test_transform_builds_dim_port_without_bronze(self) -> None:
        self._insert_port("SGSIN", "Singapore", "SG", None, 1.28, 103.85)

        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "no_bronze")
        self.assertEqual(result["port_quality"]["status"], "PASS")
        self.assertEqual(
            self.con.execute("SELECT count(*) FROM dim_port").fetchone()[0], 1
        )

    def test_transform_builds_dim_port_with_empty_bronze(self) -> None:
        self._insert_port("SGSIN", "Singapore", "SG", None, 1.28, 103.85)
        self.con.execute(
            """
            CREATE TABLE raw_ais_stream (
                received_at TIMESTAMP,
                message_type VARCHAR,
                raw_json JSON
            )
            """
        )

        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["port_quality"]["status"], "PASS")
        self.assertEqual(
            self.con.execute("SELECT count(*) FROM dim_port").fetchone()[0], 1
        )

    def test_publish_includes_dim_port(self) -> None:
        self._insert_port("SGSIN", "Singapore", "SG", None, 1.28, 103.85)
        self.con.execute(
            """
            CREATE TABLE raw_ais_stream (
                received_at TIMESTAMP,
                message_type VARCHAR,
                raw_json JSON
            )
            """
        )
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
            self.assertEqual(
                reader.execute("SELECT count(*) FROM dim_port").fetchone()[0], 1
            )
            self.assertEqual(
                reader.execute(
                    "SELECT port_code FROM dim_port"
                ).fetchone()[0],
                "SGSIN",
            )
        finally:
            reader.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
