"""Offline tests for the Phase 1 reference loader.

These tests never touch the live warehouse or the 25 MB Marine Regions
shapefile.  They build tiny CSV/GeoJSON fixtures in a temporary directory and
exercise ``reference.py`` against a throw-away DuckDB file.

The DuckDB ``spatial`` extension is required for the reference schema; the
tests are skipped when it is not already installed (they never download it).

Run with::

    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import csv
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

import duckdb

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

import reference  # noqa: E402

UNLOCODE_COLUMNS = [
    "change",
    "country",
    "location",
    "name",
    "name_ascii",
    "subdivision",
    "function",
    "status",
    "date",
    "iata",
    "coordinates",
    "remarks",
]

UPPLY_COLUMNS = [
    "code",
    "name",
    "country_code",
    "zone_code",
    "latitude",
    "longitude",
]

AREA_PROPERTIES = [
    "UNION",
    "MRGID_EEZ",
    "TERRITORY1",
    "ISO_TER1",
    "SOVEREIGN1",
    "ISO_SOV1",
    "POL_TYPE",
    "AREA_KM2",
    "Y_1",
    "x_1",
]


def _spatial_available() -> bool:
    """True when the spatial extension can be loaded without installing it."""
    con = duckdb.connect()
    try:
        con.execute("LOAD spatial")
        return True
    except Exception:
        return False
    finally:
        con.close()


@unittest.skipUnless(
    _spatial_available(), "DuckDB spatial extension is not installed"
)
class ReferenceLoaderTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_reference_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "reference.duckdb")
        self.con = duckdb.connect(self.db_path)
        self.assertTrue(reference.ensure_spatial(self.con, allow_install=False))
        self.con.execute(reference.read_sql(reference.SCHEMA_SQL))

    def tearDown(self) -> None:
        self.con.close()
        self._tmp.cleanup()

    # -- fixture helpers --------------------------------------------------- #

    def _write_upply(self) -> str:
        path = os.path.join(self.tmp, "upply.csv")
        with open(path, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle, delimiter=";")
            writer.writerow(UPPLY_COLUMNS)
            writer.writerow(["SGSIN", "Singapore", "SG", "", "1.28", "103.85"])
            writer.writerow(["MYPKG", "Port Klang", "MY", "", "3.0", "101.4"])
            writer.writerow(
                ["MYPKG", "Port Klang Duplicate", "MY", "", "3.1", "101.5"]
            )
            writer.writerow(["PEBGA", "Petrobras", "BR", "", "-22.9", "-43.2"])
            # Invalid coordinates must be filtered out, not fail the load.
            writer.writerow(["BAD01", "Bad Port", "XX", "", "999", "999"])
        return path

    def _write_unlocode(self) -> str:
        path = os.path.join(self.tmp, "UNLOCODE CodeListPart9.csv")
        rows = [
            # Collision with Upply: Upply must win.
            ["|", "SG", "SIN", "Singapore UN/LOCODE", "Singapore", "", "1--45---",
             "AI", "2401", "", "0117N 10351E", ""],
            ["|", "MY", "PKG", "Port Klang UN/LOCODE", "Port Klang", "", "1--45---",
             "AI", "2401", "", "0300N 10124E", ""],
            # New port, included.
            ["|", "SG", "TPG", "Tanjong Pagar", "Tanjong Pagar", "", "1--45---",
             "AI", "2401", "", "0116N 10351E", ""],
            # Duplicate code, deduplicated by name.
            ["|", "SG", "TPG", "Tanjong Pagar Terminal", "Tanjong Pagar Terminal",
             "", "1--45---", "AI", "2401", "", "0116N 10351E", ""],
            # Not a port (function does not start with 1).
            ["|", "SG", "NPT", "Non Port", "Non Port", "", "----5---", "AI",
             "2401", "", "0117N 10351E", ""],
            # Port without coordinates.
            ["|", "SG", "NOC", "No Coords", "No Coords", "", "1--45---", "AI",
             "2401", "", "", ""],
            # Unparseable coordinates.
            ["|", "SG", "BAD", "Bad Format", "Bad Format", "", "1--45---", "AI",
             "2401", "", "not-coordinates", ""],
        ]
        with open(path, "w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            for row in rows:
                writer.writerow(row)
        return path

    def _write_areas_geojson(self) -> str:
        path = os.path.join(self.tmp, "areas.geojson")
        features = [
            {
                "type": "Feature",
                "properties": {
                    "UNION": "Testland",
                    "MRGID_EEZ": 1,
                    "TERRITORY1": "Testland",
                    "ISO_TER1": "TST",
                    "SOVEREIGN1": "Testland",
                    "ISO_SOV1": "TST",
                    "POL_TYPE": "Union EEZ and country",
                    "AREA_KM2": 100,
                    "Y_1": 1.0,
                    "x_1": 1.0,
                },
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[0, 0], [2, 0], [2, 2], [0, 2], [0, 0]]],
                },
            },
            {
                "type": "Feature",
                "properties": {
                    "UNION": "Landlocked",
                    "MRGID_EEZ": None,
                    "TERRITORY1": "Landlocked",
                    "ISO_TER1": "LND",
                    "SOVEREIGN1": "Landlocked",
                    "ISO_SOV1": "LND",
                    "POL_TYPE": "Landlocked country",
                    "AREA_KM2": 10,
                    "Y_1": 3.5,
                    "x_1": 3.5,
                },
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[3, 3], [4, 3], [4, 4], [3, 4], [3, 3]]],
                },
            },
        ]
        with open(path, "w", encoding="utf-8") as handle:
            json.dump({"type": "FeatureCollection", "features": features}, handle)
        return path

    # -- ports ------------------------------------------------------------- #

    def test_load_ports_merges_sources_and_parses_coordinates(self) -> None:
        upply = self._write_upply()
        unlocode = self._write_unlocode()

        result = reference.load_ports(self.con, upply, unlocode)

        self.assertEqual(result["status"], "loaded")
        self.assertEqual(result["rows"], 4)
        self.assertEqual(result["upply_rows"], 3)
        self.assertEqual(result["unlocode_rows"], 1)
        self.assertEqual(result["validation"]["status"], "PASS")

        rows = {
            row[0]: row
            for row in self.con.execute(
                """
                SELECT port_code, port_name, latitude, longitude, source
                FROM silver_ports
                """
            ).fetchall()
        }

        # Upply wins collisions.
        self.assertEqual(rows["SGSIN"][1], "Singapore")
        self.assertEqual(rows["SGSIN"][4], "upply")
        self.assertEqual(rows["MYPKG"][1], "Port Klang")
        self.assertEqual(rows["MYPKG"][4], "upply")
        self.assertEqual(rows["PEBGA"][4], "upply")

        # UN/LOCODE fills a code Upply does not carry.
        self.assertEqual(rows["SGTPG"][1], "Tanjong Pagar")
        self.assertEqual(rows["SGTPG"][4], "unlocode")
        self.assertAlmostEqual(rows["SGTPG"][2], 1 + 16 / 60, places=6)
        self.assertAlmostEqual(rows["SGTPG"][3], 103 + 51 / 60, places=6)

        # Non-port rows and rows without usable coordinates are excluded.
        self.assertNotIn("SGNPT", rows)
        self.assertNotIn("SGNOC", rows)
        self.assertNotIn("SGBAD", rows)
        self.assertNotIn("BAD01", rows)

    def test_load_ports_records_metadata(self) -> None:
        upply = self._write_upply()
        unlocode = self._write_unlocode()
        reference.load_ports(self.con, upply, unlocode)

        metadata = {
            row[0]: row
            for row in self.con.execute(
                """
                SELECT dataset_name, row_count, validation_status, license
                FROM reference_dataset_metadata
                """
            ).fetchall()
        }

        self.assertEqual(metadata["upply_seaports"][1], 3)
        self.assertEqual(metadata["unlocode_seaports"][1], 1)
        self.assertEqual(metadata["silver_ports"][1], 4)
        for name in ("upply_seaports", "unlocode_seaports", "silver_ports"):
            self.assertEqual(metadata[name][2], "PASS")
            self.assertIsNotNone(metadata[name][3])

    def test_load_ports_skips_when_source_hash_is_unchanged(self) -> None:
        upply = self._write_upply()
        unlocode = self._write_unlocode()

        first = reference.load_ports(self.con, upply, unlocode)
        second = reference.load_ports(self.con, upply, unlocode)
        forced = reference.load_ports(self.con, upply, unlocode, force=True)

        self.assertEqual(first["status"], "loaded")
        self.assertEqual(second["status"], "skipped")
        self.assertEqual(second["file_hash"], first["file_hash"])
        self.assertEqual(forced["status"], "loaded")
        self.assertEqual(
            self.con.execute("SELECT count(*) FROM silver_ports").fetchone()[0], 4
        )

    # -- areas ------------------------------------------------------------- #

    def test_load_areas_uses_mrgid_and_union_fallback(self) -> None:
        areas = self._write_areas_geojson()

        result = reference.load_maritime_areas(self.con, areas)

        self.assertEqual(result["status"], "loaded")
        self.assertEqual(result["rows"], 2)
        self.assertEqual(result["validation"]["status"], "PASS")
        self.assertEqual(result["validation"]["crs"], "EPSG:4326")

        rows = {
            row[0]: row
            for row in self.con.execute(
                """
                SELECT source_area_id, area_name, pol_type
                FROM silver_maritime_areas
                """
            ).fetchall()
        }
        self.assertEqual(rows["1"][1], "Testland")
        self.assertEqual(rows["UNION:Landlocked"][1], "Landlocked")
        self.assertEqual(rows["UNION:Landlocked"][2], "Landlocked country")

        inside = self.con.execute(
            """
            SELECT area_name
            FROM silver_maritime_areas
            WHERE ST_Contains(geometry, ST_Point(1.0, 1.0))
            """
        ).fetchall()
        self.assertEqual(inside, [("Testland",)])

        metadata = self.con.execute(
            """
            SELECT row_count, validation_status, crs
            FROM reference_dataset_metadata
            WHERE dataset_name = ?
            """,
            [reference.DATASET_AREAS],
        ).fetchone()
        self.assertEqual(metadata, (2, "PASS", "EPSG:4326"))

    def test_load_areas_skips_when_source_hash_is_unchanged(self) -> None:
        areas = self._write_areas_geojson()

        first = reference.load_maritime_areas(self.con, areas)
        second = reference.load_maritime_areas(self.con, areas)

        self.assertEqual(first["status"], "loaded")
        self.assertEqual(second["status"], "skipped")
        self.assertEqual(
            self.con.execute(
                "SELECT count(*) FROM silver_maritime_areas"
            ).fetchone()[0],
            2,
        )

    def test_source_crs_is_read_from_geojson(self) -> None:
        areas = self._write_areas_geojson()
        self.assertEqual(reference._source_crs(self.con, areas), "EPSG:4326")

    # -- spatial index ----------------------------------------------------- #

    def _area_index_names(self) -> list[str]:
        return [
            row[0]
            for row in self.con.execute(
                "SELECT index_name FROM duckdb_indexes() "
                "WHERE table_name = 'silver_maritime_areas'"
            ).fetchall()
        ]

    def test_load_all_rebuilds_the_area_spatial_index_after_a_reload(self) -> None:
        upply = self._write_upply()
        unlocode = self._write_unlocode()
        areas = self._write_areas_geojson()

        with mock.patch.object(
            reference,
            "rebuild_area_spatial_index",
            wraps=reference.rebuild_area_spatial_index,
        ) as rebuild:
            result = reference.load_all(
                self.con,
                upply_csv=upply,
                unlocode_glob=unlocode,
                areas_shp=areas,
            )

        self.assertEqual(result["areas"]["status"], "loaded")
        rebuild.assert_called_once()
        self.assertIn(reference.AREA_SPATIAL_INDEX, self._area_index_names())

        # The rebuilt index is usable, not just present.
        inside = self.con.execute(
            """
            SELECT area_name
            FROM silver_maritime_areas
            WHERE ST_Contains(geometry, ST_Point(1.0, 1.0))
            """
        ).fetchall()
        self.assertEqual(inside, [("Testland",)])

    def test_load_all_does_not_rebuild_when_areas_are_skipped(self) -> None:
        upply = self._write_upply()
        unlocode = self._write_unlocode()
        areas = self._write_areas_geojson()

        first = reference.load_all(
            self.con, upply_csv=upply, unlocode_glob=unlocode, areas_shp=areas
        )
        self.assertEqual(first["areas"]["status"], "loaded")

        with mock.patch.object(
            reference,
            "rebuild_area_spatial_index",
            wraps=reference.rebuild_area_spatial_index,
        ) as rebuild:
            second = reference.load_all(
                self.con,
                upply_csv=upply,
                unlocode_glob=unlocode,
                areas_shp=areas,
            )

        self.assertEqual(second["areas"]["status"], "skipped")
        rebuild.assert_not_called()
        self.assertIn(reference.AREA_SPATIAL_INDEX, self._area_index_names())

    def test_rebuild_area_spatial_index_restores_a_dropped_index(self) -> None:
        areas = self._write_areas_geojson()
        reference.load_maritime_areas(self.con, areas)

        self.con.execute(f"DROP INDEX IF EXISTS {reference.AREA_SPATIAL_INDEX}")
        self.assertNotIn(reference.AREA_SPATIAL_INDEX, self._area_index_names())

        self.assertTrue(reference.rebuild_area_spatial_index(self.con))
        self.assertIn(reference.AREA_SPATIAL_INDEX, self._area_index_names())

    def test_rebuild_area_spatial_index_returns_false_without_table(self) -> None:
        self.con.execute("DROP TABLE silver_maritime_areas")
        self.assertFalse(reference.rebuild_area_spatial_index(self.con))

    # -- validation -------------------------------------------------------- #

    def test_validate_areas_accepts_expected_crs_fallback(self) -> None:
        # Simulate an older table whose column lost the CRS annotation.
        self.con.execute("DROP TABLE silver_maritime_areas")
        self.con.execute(
            """
            CREATE TABLE silver_maritime_areas (
                source_area_id VARCHAR,
                pol_type VARCHAR,
                geometry GEOMETRY
            )
            """
        )
        self.con.execute(
            """
            INSERT INTO silver_maritime_areas
            VALUES (
                '1', 'Union EEZ and country',
                ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))')
            )
            """
        )

        without_fallback = reference.validate_areas(self.con)
        with_fallback = reference.validate_areas(
            self.con, expected_crs="EPSG:4326"
        )

        self.assertEqual(without_fallback["status"], "FAIL")
        self.assertIsNone(without_fallback["crs"])
        self.assertEqual(with_fallback["status"], "PASS")
        self.assertEqual(with_fallback["crs"], "EPSG:4326")

    def test_validate_ports_warns_on_missing_name_but_passes_geometry(self) -> None:
        self.con.execute(
            """
            INSERT INTO silver_ports
                (port_code, port_name, country_code, zone_code,
                 latitude, longitude, source, source_version, source_file, loaded_at)
            VALUES ('TST01', NULL, 'TS', NULL, 1.0, 2.0, 'test', 'v1', 'test.csv',
                    CURRENT_TIMESTAMP)
            """
        )

        result = reference.validate_ports(self.con)

        self.assertEqual(result["status"], "WARN")
        self.assertEqual(result["rows"], 1)
        self.assertEqual(result["missing_names"], 1)
        self.assertEqual(result["invalid_coords"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
