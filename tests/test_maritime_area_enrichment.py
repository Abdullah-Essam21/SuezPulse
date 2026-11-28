"""Offline tests for the Phase 5 maritime spatial enrichment.

Every test uses a throw-away DuckDB file with a tiny Marine Regions fixture:
three square polygons (one nested inside another, one far away) and a handful
of AIS positions.  The spatial extension is loaded locally; the live warehouse
and the real shapefile are never touched.  Run with::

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
import reference  # noqa: E402
import transform  # noqa: E402

T0 = datetime(2024, 1, 1, 0, 0, 0)
BASE_MMSI = 700000000
OUTER_WKT = "POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))"
INNER_WKT = "POLYGON((0.5 0.5, 0.5 1.5, 1.5 1.5, 1.5 0.5, 0.5 0.5))"
FAR_WKT = "POLYGON((10 10, 10 11, 11 11, 11 10, 10 10))"


class MaritimeAreaEnrichmentTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_area_enrich_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "area_enrich.duckdb")
        self.con = duckdb.connect(self.db_path)
        reference.ensure_spatial(self.con)
        self.con.execute(transform.read_sql(transform.SCHEMA_SQL))
        self.con.execute(reference.read_sql(reference.SCHEMA_SQL))
        self._create_bronze()
        self._insert_area("1", "Outer", OUTER_WKT, 1000)
        self._insert_area("2", "Inner", INNER_WKT, 100)
        self._insert_area("3", "Far", FAR_WKT, 500)
        self._set_reference_loaded_at("2026-01-01 00:00:00")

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

    def _insert_area(
        self,
        source_area_id: str,
        area_name: str,
        wkt: str,
        area_km2: int,
        *,
        loaded_at: str = "2026-01-01 00:00:00",
    ) -> None:
        self.con.execute(
            """
            INSERT INTO silver_maritime_areas
                (source_area_id, area_name, territory_name, territory_iso3,
                 sovereign_name, sovereign_iso3, pol_type, area_km2,
                 centroid_lat, centroid_lon, geometry, source, source_version,
                 source_file, loaded_at)
            VALUES (?, ?, ?, 'TST', ?, 'TST', 'Union EEZ and country', ?,
                    0.0, 0.0, ST_GeomFromText(?), 'marine_regions', 'v1',
                    'test.shp', ?)
            """,
            [source_area_id, area_name, area_name, area_name, area_km2, wkt, loaded_at],
        )

    def _set_reference_loaded_at(
        self, loaded_at: str, version: str = "v1"
    ) -> None:
        self.con.execute(
            """
            INSERT INTO reference_dataset_metadata
                (dataset_name, source, source_version, loaded_at)
            VALUES ('marine_regions_areas', 'marine_regions', ?, ?)
            ON CONFLICT (dataset_name) DO UPDATE SET
                source_version = EXCLUDED.source_version,
                loaded_at      = EXCLUDED.loaded_at
            """,
            [version, loaded_at],
        )

    def _insert_position(
        self,
        index: int,
        latitude: float,
        longitude: float,
        *,
        received_at: datetime | None = None,
    ) -> int:
        mmsi = BASE_MMSI + index
        received = received_at if received_at is not None else T0 + timedelta(minutes=index)
        payload = {
            "MessageType": "PositionReport",
            "MetaData": {
                "MMSI": mmsi,
                "MMSI_String": str(mmsi),
                "ShipName": f"VESSEL {mmsi}",
                "latitude": latitude,
                "longitude": longitude,
                "time_utc": (T0 + timedelta(minutes=index)).strftime(
                    "%Y-%m-%d %H:%M:%S.000000000 +0000 UTC"
                ),
            },
            "Message": {
                "PositionReport": {
                    "UserID": mmsi,
                    "MessageID": 1,
                    "Latitude": latitude,
                    "Longitude": longitude,
                    "Sog": 0.0,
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
        return mmsi

    def _keys_by_mmsi(self) -> dict[int, str | None]:
        cursor = self.con.execute(
            """
            SELECT f.mmsi, d.area_name
            FROM fact_position_reports f
            LEFT JOIN dim_maritime_area d
              ON d.maritime_area_key = f.maritime_area_key
            ORDER BY f.mmsi
            """
        )
        return {int(mmsi): area for mmsi, area in cursor.fetchall()}

    def _marker(self):
        return self.con.execute(
            "SELECT last_received_at FROM transform_state WHERE pipeline = ?",
            [transform.MARITIME_AREA_MARKER],
        ).fetchone()

    def _count(self, table: str) -> int:
        return int(self.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])

    # -- matching ---------------------------------------------------------- #

    def test_matches_overlaps_boundaries_and_unmatched_points(self) -> None:
        overlap = self._insert_position(1, 1.0, 1.0)       # Outer + Inner
        outer_only = self._insert_position(2, 0.25, 0.25)  # Outer only
        ocean = self._insert_position(3, 5.0, 5.0)         # No polygon
        far = self._insert_position(4, 10.5, 10.5)         # Far
        boundary = self._insert_position(5, 0.0, 0.0)      # Outer boundary

        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "ok")
        quality = result["spatial_quality"]
        self.assertEqual(quality["status"], "PASS", quality["notes"])
        self.assertEqual(quality["rows"], 5)
        self.assertEqual(quality["matched_rows"], 4)
        self.assertEqual(quality["unmatched_rows"], 1)
        self.assertEqual(quality["invalid_coordinates"], 0)
        self.assertEqual(quality["invalid_coordinates_with_key"], 0)
        self.assertEqual(quality["orphan_keys"], 0)
        self.assertEqual(quality["reference_rows"], 3)

        keys = self._keys_by_mmsi()
        # The smaller overlapping area wins deterministically.
        self.assertEqual(keys[overlap], "Inner")
        self.assertEqual(keys[outer_only], "Outer")
        self.assertIsNone(keys[ocean])
        self.assertEqual(keys[far], "Far")
        # ST_Covers includes the polygon boundary.
        self.assertEqual(keys[boundary], "Outer")

        marker = self._marker()
        self.assertIsNotNone(marker)
        self.assertEqual(marker[0], datetime(2026, 1, 1))

    def test_unmatched_observations_are_counted_not_invented(self) -> None:
        self._insert_position(1, 5.0, 5.0)

        result = transform.run_transform(self.con)

        quality = result["spatial_quality"]
        self.assertEqual(quality["status"], "PASS", quality["notes"])
        self.assertEqual(quality["matched_rows"], 0)
        self.assertEqual(quality["unmatched_rows"], 1)
        self.assertEqual(
            self.con.execute(
                "SELECT count(*) FROM fact_position_reports "
                "WHERE maritime_area_key IS NOT NULL"
            ).fetchone()[0],
            0,
        )

    # -- incremental behaviour --------------------------------------------- #

    def test_incremental_run_only_enriches_new_facts(self) -> None:
        first = self._insert_position(1, 1.0, 1.0)
        second = self._insert_position(2, 0.25, 0.25)
        transform.run_transform(self.con)
        before = self._keys_by_mmsi()

        third = self._insert_position(
            3,
            10.5,
            10.5,
            received_at=T0 + timedelta(minutes=30),
        )
        result = transform.run_transform(self.con)

        self.assertEqual(result["spatial_quality"]["status"], "PASS")
        after = self._keys_by_mmsi()
        self.assertEqual(after[first], before[first])
        self.assertEqual(after[second], before[second])
        self.assertEqual(after[third], "Far")
        self.assertEqual(self._count("fact_position_reports"), 3)

    def test_legacy_backfill_assigns_keys_once(self) -> None:
        self._insert_position(1, 1.0, 1.0)
        self._insert_position(2, 0.25, 0.25)
        transform.run_transform(self.con)

        # Simulate a pre-Phase-5 warehouse: keys are NULL and the marker is
        # absent, while the facts themselves remain.
        self.con.execute(
            "UPDATE fact_position_reports SET maritime_area_key = NULL"
        )
        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.MARITIME_AREA_MARKER],
        )

        result = transform.run_transform(self.con)

        self.assertEqual(result["spatial_quality"]["status"], "PASS")
        keys = self._keys_by_mmsi()
        self.assertEqual(sorted(keys.values(), key=lambda value: value or ""), ["Inner", "Outer"])
        self.assertIsNotNone(self._marker())

    def test_repeated_transform_is_idempotent(self) -> None:
        self._insert_position(1, 1.0, 1.0)
        self._insert_position(2, 0.25, 0.25)
        transform.run_transform(self.con)
        before = self._keys_by_mmsi()

        result = transform.run_transform(self.con)
        after = self._keys_by_mmsi()

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["spatial_quality"]["status"], "PASS")
        self.assertEqual(before, after)
        self.assertEqual(self._count("fact_position_reports"), 2)

    def test_full_refresh_rebuilds_spatial_keys(self) -> None:
        self._insert_position(1, 1.0, 1.0)
        self._insert_position(2, 10.5, 10.5)
        transform.run_transform(self.con)

        result = transform.run_transform(self.con, full_refresh=True)

        self.assertEqual(result["spatial_quality"]["status"], "PASS")
        keys = self._keys_by_mmsi()
        self.assertEqual(sorted(keys.values(), key=lambda value: value or ""), ["Far", "Inner"])
        self.assertEqual(self._count("fact_position_reports"), 2)

    # -- reference changes -------------------------------------------------- #

    def test_reference_reload_reenriches_all_facts(self) -> None:
        overlap = self._insert_position(1, 1.0, 1.0)
        outer_only = self._insert_position(2, 0.25, 0.25)
        transform.run_transform(self.con)
        self.assertEqual(self._keys_by_mmsi()[overlap], "Inner")

        # A new Marine Regions snapshot drops the inner polygon.
        self.con.execute(
            "DELETE FROM silver_maritime_areas WHERE source_area_id = '2'"
        )
        self._set_reference_loaded_at("2026-02-01 00:00:00", version="v2")

        result = transform.run_transform(self.con)

        self.assertEqual(result["spatial_quality"]["status"], "PASS")
        keys = self._keys_by_mmsi()
        self.assertEqual(keys[overlap], "Outer")
        self.assertEqual(keys[outer_only], "Outer")
        self.assertNotIn("Inner", set(keys.values()))

    def test_removed_reference_areas_clear_stale_keys(self) -> None:
        self._insert_position(1, 1.0, 1.0)
        self._insert_position(2, 0.25, 0.25)
        transform.run_transform(self.con)
        self.assertNotIn(None, self._keys_by_mmsi().values())

        # An empty source does not wipe the dimension (Phase 3 guard), but the
        # spatial pass must still stop matching against the missing polygons.
        self.con.execute("DELETE FROM silver_maritime_areas")
        self._set_reference_loaded_at("2026-03-01 00:00:00", version="v3")

        result = transform.run_transform(self.con)

        quality = result["spatial_quality"]
        self.assertEqual(quality["status"], "PASS", quality["notes"])
        self.assertEqual(quality["matched_rows"], 0)
        self.assertEqual(quality["orphan_keys"], 0)
        self.assertEqual(set(self._keys_by_mmsi().values()), {None})

    # -- coordinate validation --------------------------------------------- #

    def test_invalid_coordinates_are_left_null(self) -> None:
        self._insert_position(1, 1.0, 1.0)
        transform.run_transform(self.con)
        report_id = self.con.execute(
            "SELECT report_id FROM fact_position_reports"
        ).fetchone()[0]

        # Corrupt one fact behind the spatial step's back, then force a
        # backfill by removing the marker.
        self.con.execute(
            "UPDATE fact_position_reports SET latitude = 95.0 WHERE report_id = ?",
            [report_id],
        )
        self.con.execute(
            "DELETE FROM transform_state WHERE pipeline = ?",
            [transform.MARITIME_AREA_MARKER],
        )

        result = transform.run_transform(self.con)

        quality = result["spatial_quality"]
        self.assertEqual(quality["status"], "PASS", quality["notes"])
        self.assertEqual(quality["invalid_coordinates"], 1)
        self.assertEqual(quality["invalid_coordinates_with_key"], 0)
        self.assertIsNone(
            self.con.execute(
                "SELECT maritime_area_key FROM fact_position_reports "
                "WHERE report_id = ?",
                [report_id],
            ).fetchone()[0]
        )

    # -- quality ------------------------------------------------------------ #

    def test_quality_fails_on_orphan_key(self) -> None:
        self._insert_position(1, 1.0, 1.0)
        transform.run_transform(self.con)
        self.con.execute(
            "UPDATE fact_position_reports SET maritime_area_key = 999999"
        )

        quality = transform.validate_position_maritime_area(self.con)

        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["orphan_keys"], 1)

    def test_quality_fails_on_key_with_invalid_coordinates(self) -> None:
        self._insert_position(1, 1.0, 1.0)
        transform.run_transform(self.con)
        valid_key = self.con.execute(
            "SELECT maritime_area_key FROM fact_position_reports"
        ).fetchone()[0]
        self.con.execute(
            "UPDATE fact_position_reports SET latitude = -95.0, maritime_area_key = ?",
            [valid_key],
        )

        quality = transform.validate_position_maritime_area(self.con)

        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["invalid_coordinates_with_key"], 1)

    def test_quality_warns_on_empty_fact_table(self) -> None:
        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["spatial_quality"]["status"], "WARN")
        self.assertEqual(result["spatial_quality"]["rows"], 0)

    # -- schema / publish --------------------------------------------------- #

    def test_fact_table_has_maritime_area_key(self) -> None:
        transform.run_transform(self.con)
        columns = [
            row[0]
            for row in self.con.execute(
                "DESCRIBE fact_position_reports"
            ).fetchall()
        ]
        self.assertIn("maritime_area_key", columns)

    def test_publish_includes_maritime_area_key(self) -> None:
        self._insert_position(1, 1.0, 1.0)
        self._insert_position(2, 10.5, 10.5)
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
            self.assertIn("maritime_area_key", columns)
            self.assertEqual(
                reader.execute(
                    "SELECT count(*) FROM fact_position_reports "
                    "WHERE maritime_area_key IS NOT NULL"
                ).fetchone()[0],
                2,
            )
            self.assertEqual(
                reader.execute("SELECT count(*) FROM dim_maritime_area").fetchone()[0],
                3,
            )
        finally:
            reader.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
