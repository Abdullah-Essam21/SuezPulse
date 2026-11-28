"""Offline tests for the Phase 3 Gold maritime-area dimension.

The tests use a throw-away DuckDB file and a minimal ``silver_maritime_areas``
fixture (scalar columns only, no geometry) so they do not depend on the
reference shapefile, the spatial extension or the live warehouse.  Run with::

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


class MaritimeAreaDimensionTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="ais_area_dim_")
        self.tmp = self._tmp.name
        self.db_path = os.path.join(self.tmp, "area_dim.duckdb")
        self.con = duckdb.connect(self.db_path)
        self.con.execute(transform.read_sql(transform.SCHEMA_SQL))
        self._create_silver_areas()

    def tearDown(self) -> None:
        self.con.close()
        self._tmp.cleanup()

    # -- helpers ----------------------------------------------------------- #

    def _create_silver_areas(self) -> None:
        # The real table also has ogc_fid / mrgid_eez / geometry.  The dimension
        # only reads the scalar columns below, so the fixture omits geometry to
        # keep the tests independent of the spatial extension.
        self.con.execute(
            """
            CREATE TABLE silver_maritime_areas (
                source_area_id VARCHAR PRIMARY KEY,
                area_name      VARCHAR NOT NULL,
                territory_iso3 VARCHAR,
                territory_name VARCHAR,
                sovereign_name VARCHAR,
                sovereign_iso3 VARCHAR,
                pol_type       VARCHAR,
                area_km2       BIGINT,
                centroid_lat   DOUBLE,
                centroid_lon   DOUBLE,
                source         VARCHAR NOT NULL,
                source_version VARCHAR,
                source_file    VARCHAR,
                loaded_at      TIMESTAMP
            )
            """
        )

    def _insert_area(
        self,
        source_area_id: str,
        area_name: str,
        country: str | None = None,
        territory_name: str | None = None,
        sovereign_name: str | None = None,
        sovereign_iso3: str | None = None,
        pol_type: str = "Union EEZ and country",
        area_km2: int = 1000,
        lat: float = 0.0,
        lon: float = 0.0,
        source: str = "marine_regions",
        version: str = "v1",
        loaded_at: str = "2026-01-01 00:00:00",
    ) -> None:
        self.con.execute(
            """
            INSERT INTO silver_maritime_areas
                (source_area_id, area_name, territory_iso3, territory_name,
                 sovereign_name, sovereign_iso3, pol_type, area_km2,
                 centroid_lat, centroid_lon, source, source_version,
                 source_file, loaded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'test.shp', ?)
            """,
            [
                source_area_id, area_name, country,
                territory_name if territory_name is not None else area_name,
                sovereign_name if sovereign_name is not None else area_name,
                sovereign_iso3 if sovereign_iso3 is not None else country,
                pol_type, area_km2, lat, lon, source, version, loaded_at,
            ],
        )

    def _build(self) -> None:
        self.con.execute(transform.read_sql(transform.MARITIME_AREA_DIM_SQL))

    def _dim_rows(self) -> dict[str, dict]:
        cursor = self.con.execute(
            """
            SELECT maritime_area_key, source_area_id, area_name, country_code,
                   territory_name, sovereign_name, sovereign_iso3, pol_type,
                   area_km2, centroid_lat, centroid_lon, source, source_version,
                   source_loaded_at, effective_from, effective_to, is_current
            FROM dim_maritime_area
            ORDER BY source_area_id
            """
        )
        columns = [description[0] for description in cursor.description]
        return {
            row[1]: dict(zip(columns, row)) for row in cursor.fetchall()
        }

    # -- build / normalization --------------------------------------------- #

    def test_builds_normalized_dimension(self) -> None:
        self._insert_area(
            " 8464 ", "  Brazil  ", country="bra",
            territory_name=" Brazil ", sovereign_name="Brazil",
            sovereign_iso3="bra", area_km2=11678267,
            lat=-10.86316, lon=-49.30546,
            source="MARINE_REGIONS", version="v1",
            loaded_at="2026-01-01 00:00:00",
        )
        self._insert_area(
            "UNION:Afghanistan", "Afghanistan", country=None,
            pol_type="Landlocked country", area_km2=641860,
            lat=33.83078, lon=66.02572,
            loaded_at="2026-01-02 00:00:00",
        )

        self._build()

        rows = self._dim_rows()
        self.assertEqual(set(rows), {"8464", "UNION:Afghanistan"})

        brazil = rows["8464"]
        self.assertEqual(brazil["area_name"], "Brazil")
        self.assertEqual(brazil["country_code"], "BRA")
        self.assertEqual(brazil["territory_name"], "Brazil")
        self.assertEqual(brazil["sovereign_name"], "Brazil")
        self.assertEqual(brazil["sovereign_iso3"], "BRA")
        self.assertEqual(brazil["source"], "marine_regions")
        self.assertEqual(brazil["area_km2"], 11678267)
        self.assertEqual(brazil["centroid_lat"], -10.86316)
        self.assertEqual(brazil["source_loaded_at"], datetime(2026, 1, 1))
        self.assertEqual(brazil["effective_from"], datetime(2026, 1, 1))
        self.assertIsNone(brazil["effective_to"])
        self.assertTrue(brazil["is_current"])
        self.assertIsInstance(brazil["maritime_area_key"], int)

        afghanistan = rows["UNION:Afghanistan"]
        self.assertIsNone(afghanistan["country_code"])
        self.assertEqual(afghanistan["pol_type"], "Landlocked country")

        self.assertEqual(
            len({row["maritime_area_key"] for row in rows.values()}), 2
        )
        quality = transform.validate_dim_maritime_area(self.con)
        self.assertEqual(quality["status"], "PASS", quality["notes"])
        self.assertEqual(quality["rows"], 2)
        self.assertEqual(quality["source_rows"], 2)

    def test_keys_are_stable_and_updates_only_touch_changed_rows(self) -> None:
        self._insert_area("8464", "Brazil", country="BRA")
        self._insert_area("UNION:Andorra", "Andorra", country="AND")
        self._build()
        first = {
            code: row["maritime_area_key"] for code, row in self._dim_rows().items()
        }

        self._build()
        second = {
            code: row["maritime_area_key"] for code, row in self._dim_rows().items()
        }
        self.assertEqual(first, second)

        self.con.execute(
            """
            UPDATE silver_maritime_areas
            SET area_name = 'Brazil (updated)',
                loaded_at = '2026-02-01 00:00:00'
            WHERE source_area_id = '8464'
            """
        )
        self._build()
        after_update = self._dim_rows()
        self.assertEqual(
            after_update["8464"]["maritime_area_key"], first["8464"]
        )
        self.assertEqual(after_update["8464"]["area_name"], "Brazil (updated)")
        self.assertEqual(
            after_update["8464"]["effective_from"], datetime(2026, 2, 1)
        )
        # The untouched area keeps its key and effective timestamp.
        self.assertEqual(
            after_update["UNION:Andorra"]["maritime_area_key"],
            first["UNION:Andorra"],
        )
        self.assertEqual(
            after_update["UNION:Andorra"]["effective_from"], datetime(2026, 1, 1)
        )

        self._insert_area(
            "UNION:Bhutan", "Bhutan", country="BTN",
            loaded_at="2026-02-02 00:00:00",
        )
        self._build()
        after_insert = self._dim_rows()
        self.assertEqual(
            after_insert["8464"]["maritime_area_key"], first["8464"]
        )
        self.assertNotIn(
            after_insert["UNION:Bhutan"]["maritime_area_key"],
            set(first.values()),
        )

    def test_removed_areas_are_deleted_but_empty_source_is_safe(self) -> None:
        self._insert_area("8464", "Brazil", country="BRA")
        self._insert_area("UNION:Andorra", "Andorra", country="AND")
        self._insert_area("UNION:Bhutan", "Bhutan", country="BTN")
        self._build()
        self.assertEqual(len(self._dim_rows()), 3)

        self.con.execute(
            "DELETE FROM silver_maritime_areas WHERE source_area_id = '8464'"
        )
        self._build()
        self.assertEqual(
            set(self._dim_rows()), {"UNION:Andorra", "UNION:Bhutan"}
        )

        self.con.execute(
            "DELETE FROM silver_maritime_areas WHERE source_area_id = 'UNION:Andorra'"
        )
        self._build()
        self.assertEqual(set(self._dim_rows()), {"UNION:Bhutan"})

        # An empty source must not wipe the dimension.
        self.con.execute("DELETE FROM silver_maritime_areas")
        self._build()
        self.assertEqual(set(self._dim_rows()), {"UNION:Bhutan"})

    # -- quality ----------------------------------------------------------- #

    def test_validate_warns_on_missing_name_and_bad_country(self) -> None:
        self._insert_area("8464", "", country="BRA")
        self._insert_area("UNION:Andorra", "Andorra", country="BR")

        self._build()
        quality = transform.validate_dim_maritime_area(self.con)

        self.assertEqual(quality["status"], "WARN")
        self.assertEqual(quality["rows"], 2)
        self.assertEqual(quality["missing_names"], 1)
        self.assertEqual(quality["invalid_countries"], 1)
        self.assertEqual(quality["duplicate_keys"], 0)
        self.assertEqual(quality["duplicate_ids"], 0)

    def test_validate_reports_empty_dimension_as_warning(self) -> None:
        quality = transform.validate_dim_maritime_area(self.con)
        self.assertEqual(quality["status"], "WARN")
        self.assertEqual(quality["rows"], 0)

    def test_validate_fails_on_coverage_gap(self) -> None:
        self._insert_area("8464", "Brazil", country="BRA")
        self._insert_area("UNION:Andorra", "Andorra", country="AND")
        self._build()

        # Remove one row behind the builder's back: the source still has it, so
        # coverage must fail.
        self.con.execute(
            "DELETE FROM dim_maritime_area WHERE source_area_id = '8464'"
        )
        quality = transform.validate_dim_maritime_area(self.con)
        self.assertEqual(quality["status"], "FAIL")
        self.assertEqual(quality["missing_from_dim"], 1)
        self.assertEqual(quality["source_rows"], 2)

        # Rebuild repairs coverage.
        self._build()
        self.assertEqual(
            transform.validate_dim_maritime_area(self.con)["status"], "PASS"
        )

    # -- transform integration --------------------------------------------- #

    def test_transform_builds_dim_maritime_area_without_bronze(self) -> None:
        self._insert_area("8464", "Brazil", country="BRA")

        result = transform.run_transform(self.con)

        self.assertEqual(result["status"], "no_bronze")
        self.assertEqual(result["maritime_area_quality"]["status"], "PASS")
        self.assertEqual(
            self.con.execute(
                "SELECT count(*) FROM dim_maritime_area"
            ).fetchone()[0],
            1,
        )

    def test_transform_builds_dim_maritime_area_with_empty_bronze(self) -> None:
        self._insert_area("8464", "Brazil", country="BRA")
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
        self.assertEqual(result["maritime_area_quality"]["status"], "PASS")
        self.assertEqual(
            self.con.execute(
                "SELECT count(*) FROM dim_maritime_area"
            ).fetchone()[0],
            1,
        )

    def test_publish_includes_dim_maritime_area(self) -> None:
        self._insert_area("8464", "Brazil", country="BRA")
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
                reader.execute(
                    "SELECT count(*) FROM dim_maritime_area"
                ).fetchone()[0],
                1,
            )
            self.assertEqual(
                reader.execute(
                    "SELECT area_name FROM dim_maritime_area"
                ).fetchone()[0],
                "Brazil",
            )
        finally:
            reader.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
