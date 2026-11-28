#!/usr/bin/env python3
"""External reference dataset loader (AIS enrichment Phase 1).

Loads the two external reference datasets into the DuckDB warehouse as Silver
tables.  Phase 1 deliberately does **not** change the Gold model:

* ``silver_ports``           - Upply seaports + a UN/LOCODE supplement
* ``silver_maritime_areas``  - Marine Regions EEZ + country union v4
* ``reference_dataset_metadata`` - provenance / lineage for every source file

The loader is separate from ``transform.py`` on purpose.  Reference data changes
rarely, while the Bronze -> Silver -> Gold cycle runs every minute; re-reading
the 25 MB shapefile on every cycle would be pointless.  The loader skips a
dataset when its source-file hash has not changed.

Run::

    python reference.py --load            # load or refresh what changed
    python reference.py --load --force    # reload everything
    python reference.py --check           # validate existing tables only

The DuckDB ``spatial`` extension is required for ``silver_maritime_areas``.
The first load installs it automatically (one-time download); later runs only
load it.  This is the only new runtime dependency of the enrichment layer.
"""

from __future__ import annotations

import argparse
import glob
import hashlib
import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import duckdb

import settings

try:  # Optional dependency; the CLI works without a .env file.
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    def load_dotenv(*_args: Any, **_kwargs: Any) -> bool:
        return False

LOG = logging.getLogger("ais.reference")

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
SQL_DIR = os.path.join(PROJECT_ROOT, "sql")

SCHEMA_SQL = "15_reference_schema.sql"
PORTS_SQL = "16_reference_ports.sql"
AREAS_SQL = "17_reference_areas.sql"

DATASET_UPPLY = "upply_seaports"
DATASET_UNLOCODE = "unlocode_seaports"
DATASET_PORTS = "silver_ports"
DATASET_AREAS = "marine_regions_areas"

AREA_SPATIAL_INDEX = "idx_silver_maritime_areas_geom"

UPPLY_URL = "https://opendata.upply.com/seaports"
UNLOCODE_URL = "https://unece.org/trade/cefact/unlocode-code-list-country-and-territory"
MARINE_REGIONS_URL = "https://www.marineregions.org/downloads.php"

UPPLY_LICENSE = "CC BY 4.0"
UNLOCODE_LICENSE = "UNECE UN/LOCODE terms of use"
MARINE_REGIONS_LICENSE = "CC BY 4.0"

UPPLY_ATTRIBUTION = "Upply (upply.com)"
UNLOCODE_ATTRIBUTION = "United Nations Economic Commission for Europe (UNECE)"
MARINE_REGIONS_ATTRIBUTION = (
    "Flanders Marine Institute (VLIZ), Marine Regions: Union of the ESRI "
    "Country shapefile and the Exclusive Economic Zones (version 4), "
    "https://doi.org/10.14284/698"
)


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #


def read_sql(name: str) -> str:
    """Read one of the packaged SQL scripts."""
    with open(os.path.join(SQL_DIR, name), "r", encoding="utf-8") as handle:
        return handle.read()


def _utc_now() -> datetime:
    """Naive UTC timestamp, matching the warehouse's TIMESTAMP convention."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _display_path(path: str) -> str:
    """Prefer a project-relative path for metadata; fall back to absolute."""
    absolute = os.path.abspath(path)
    try:
        relative = os.path.relpath(absolute, PROJECT_ROOT)
    except ValueError:  # different drive on Windows
        return absolute.replace("\\", "/")
    return relative.replace("\\", "/")


def _sql_literal(value: str) -> str:
    """Render a string as a safe SQL literal (paths use forward slashes)."""
    return "'" + str(value).replace("\\", "/").replace("'", "''") + "'"


def _render(sql: str, **values: str) -> str:
    """Replace ``{{NAME}}`` placeholders with escaped SQL string literals."""
    for key, value in values.items():
        sql = sql.replace("{{" + key + "}}", _sql_literal(value))
    return sql


def _sha256_files(paths: Iterable[str]) -> str:
    """SHA-256 over the sorted source files, including their names."""
    digest = hashlib.sha256()
    for path in sorted(paths):
        digest.update(os.path.basename(path).encode("utf-8"))
        digest.update(b"\0")
        with open(path, "rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    return digest.hexdigest()


def _file_stats(paths: Iterable[str]) -> Tuple[int, Optional[datetime]]:
    """Total size and newest mtime (used as a best-effort download timestamp)."""
    total = 0
    newest: Optional[datetime] = None
    for path in paths:
        stat = os.stat(path)
        total += stat.st_size
        stamp = datetime.fromtimestamp(stat.st_mtime, timezone.utc).replace(tzinfo=None)
        if newest is None or stamp > newest:
            newest = stamp
    return total, newest


def _require_files(paths: Iterable[str], label: str) -> List[str]:
    """Return the existing paths or raise a clear, actionable error."""
    paths = list(paths)
    missing = [path for path in paths if not os.path.exists(path)]
    if missing:
        raise FileNotFoundError(
            f"{label}: source file(s) not found:\n  " + "\n  ".join(missing)
        )
    return paths


def _table_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    row = con.execute(
        """
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = current_schema() AND table_name = ?
        """,
        [name],
    ).fetchone()
    return row is not None


def _table_count(con: duckdb.DuckDBPyConnection, name: str) -> int:
    if not _table_exists(con, name):
        return 0
    return int(con.execute(f"SELECT count(*) FROM {name}").fetchone()[0])


def _source_crs(con: duckdb.DuckDBPyConnection, shp_path: str) -> Optional[str]:
    """Read the CRS declared by a shapefile, or ``None`` when unavailable.

    The spatial extension does not persist a typed-geometry CRS annotation
    across connections, so ``ST_CRS`` on a reopened table always returns NULL.
    Validation therefore needs the source CRS as a fallback.
    """
    if not os.path.exists(shp_path):
        return None
    try:
        row = con.execute(
            f"SELECT ST_CRS(geom) FROM ST_Read({_sql_literal(shp_path)}) LIMIT 1"
        ).fetchone()
    except Exception as exc:  # pragma: no cover - depends on spatial extension
        LOG.debug("Could not read source CRS from %s: %s", shp_path, exc)
        return None
    return row[0] if row else None


def _get_metadata(
    con: duckdb.DuckDBPyConnection, dataset_name: str
) -> Optional[Dict[str, Any]]:
    if not _table_exists(con, "reference_dataset_metadata"):
        return None
    cursor = con.execute(
        "SELECT * FROM reference_dataset_metadata WHERE dataset_name = ?",
        [dataset_name],
    )
    row = cursor.fetchone()
    if row is None:
        return None
    columns = [description[0] for description in cursor.description]
    return dict(zip(columns, row))


def _upsert_metadata(con: duckdb.DuckDBPyConnection, values: Dict[str, Any]) -> None:
    columns = (
        "dataset_name", "source", "source_url", "source_version", "source_files",
        "file_hash", "file_size_bytes", "license", "attribution", "crs",
        "row_count", "downloaded_at", "processed_at", "validation_status",
        "validation_notes", "loaded_at",
    )
    placeholders = ", ".join("?" for _ in columns)
    updates = ", ".join(
        f"{column} = EXCLUDED.{column}" for column in columns if column != "dataset_name"
    )
    con.execute(
        f"""
        INSERT INTO reference_dataset_metadata ({', '.join(columns)})
        VALUES ({placeholders})
        ON CONFLICT (dataset_name) DO UPDATE SET {updates}
        """,
        [values.get(column) for column in columns],
    )


def ensure_spatial(
    con: duckdb.DuckDBPyConnection,
    *,
    allow_install: bool = True,
    log: logging.Logger = LOG,
) -> bool:
    """Load the DuckDB spatial extension, installing it once if necessary."""
    try:
        con.execute("LOAD spatial")
        return True
    except Exception:
        if not allow_install:
            log.error(
                "DuckDB spatial extension is not installed. Run "
                "`python reference.py --load` once, or `INSTALL spatial; LOAD spatial;`."
            )
            return False
        try:
            con.execute("INSTALL spatial")
            con.execute("LOAD spatial")
            return True
        except Exception as exc:  # pragma: no cover - network/permission issues
            log.error(
                "Could not install/load the DuckDB spatial extension: %s\n"
                "Install it once with `INSTALL spatial; LOAD spatial;` and retry.",
                exc,
            )
            return False


# --------------------------------------------------------------------------- #
# Validation
# --------------------------------------------------------------------------- #


def validate_ports(con: duckdb.DuckDBPyConnection) -> Dict[str, Any]:
    """Run the Phase 1 port quality checks against ``silver_ports``."""
    row = con.execute(
        """
        SELECT
            count(*)                                                          AS rows,
            count(*) FILTER (WHERE source = 'upply')                          AS upply_rows,
            count(*) FILTER (WHERE source = 'unlocode')                       AS unlocode_rows,
            count(*) - count(DISTINCT port_code)                              AS duplicate_codes,
            count(*) FILTER (WHERE port_name IS NULL)                         AS missing_names,
            count(*) FILTER (WHERE latitude IS NULL OR longitude IS NULL)     AS missing_coords,
            count(*) FILTER (
                WHERE latitude NOT BETWEEN -90.0 AND 90.0
                   OR longitude NOT BETWEEN -180.0 AND 180.0
            )                                                                 AS invalid_coords,
            count(*) FILTER (
                WHERE NOT regexp_matches(port_code, '^[A-Z]{2}[A-Z0-9]{3}$')
            )                                                                 AS invalid_codes
        FROM silver_ports
        """
    ).fetchone()

    duplicate_coords = con.execute(
        """
        SELECT count(*) FROM (
            SELECT latitude, longitude, count(*) AS n
            FROM silver_ports
            GROUP BY 1, 2
            HAVING count(*) > 1
        )
        """
    ).fetchone()[0]

    result = {
        "rows": int(row[0]),
        "upply_rows": int(row[1]),
        "unlocode_rows": int(row[2]),
        "duplicate_codes": int(row[3]),
        "missing_names": int(row[4]),
        "missing_coords": int(row[5]),
        "invalid_coords": int(row[6]),
        "invalid_codes": int(row[7]),
        "duplicate_coordinate_groups": int(duplicate_coords),
    }

    failures = (
        result["rows"] == 0,
        result["duplicate_codes"] > 0,
        result["missing_coords"] > 0,
        result["invalid_coords"] > 0,
        result["invalid_codes"] > 0,
    )
    if any(failures):
        result["status"] = "FAIL"
    elif result["missing_names"] > 0:
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']} (upply={result['upply_rows']}, "
        f"unlocode={result['unlocode_rows']}); "
        f"duplicate_codes={result['duplicate_codes']}; "
        f"missing_names={result['missing_names']}; "
        f"missing_coords={result['missing_coords']}; "
        f"invalid_coords={result['invalid_coords']}; "
        f"invalid_codes={result['invalid_codes']}; "
        f"duplicate_coordinate_groups={result['duplicate_coordinate_groups']}"
    )
    return result


def validate_areas(
    con: duckdb.DuckDBPyConnection,
    *,
    expected_crs: Optional[str] = None,
) -> Dict[str, Any]:
    """Run the Phase 1 maritime-area quality checks.

    ``expected_crs`` is the CRS read from the source shapefile.  It is used as
    a fallback when the stored column is a generic ``GEOMETRY`` (older schema),
    because a generic column does not carry the CRS annotation even though the
    coordinates themselves are still EPSG:4326.
    """
    row = con.execute(
        """
        SELECT
            count(*)                                                          AS rows,
            count(*) - count(DISTINCT source_area_id)                         AS duplicate_ids,
            count(*) FILTER (
                WHERE source_area_id IS NULL OR source_area_id = ''
            )                                                                 AS missing_ids,
            count(*) FILTER (
                WHERE geometry IS NULL OR ST_IsEmpty(geometry)
            )                                                                 AS empty_geoms,
            count(*) FILTER (WHERE NOT ST_IsValid(geometry))                  AS invalid_geoms,
            count(DISTINCT ST_CRS(geometry))                                  AS crs_count,
            min(ST_CRS(geometry))                                             AS crs
        FROM silver_maritime_areas
        """
    ).fetchone()

    pol_types = con.execute(
        """
        SELECT pol_type, count(*) AS n
        FROM silver_maritime_areas
        GROUP BY 1
        ORDER BY 2 DESC
        """
    ).fetchall()

    stored_crs = row[6]
    # A generic GEOMETRY column does not carry the CRS annotation, so ST_CRS
    # returns NULL even though the coordinates are still EPSG:4326.  Fall back
    # to the source shapefile CRS when the caller knows it.
    effective_crs = stored_crs or expected_crs
    if stored_crs is not None and expected_crs is not None:
        crs_matches = stored_crs == expected_crs
    else:
        crs_matches = effective_crs == "EPSG:4326"

    result = {
        "rows": int(row[0]),
        "duplicate_ids": int(row[1]),
        "missing_ids": int(row[2]),
        "empty_geoms": int(row[3]),
        "invalid_geoms": int(row[4]),
        "crs_count": int(row[5]),
        "crs": effective_crs,
        "stored_crs": stored_crs,
        "pol_types": {str(name): int(count) for name, count in pol_types},
    }

    failures = (
        result["rows"] == 0,
        result["duplicate_ids"] > 0,
        result["missing_ids"] > 0,
        result["empty_geoms"] > 0,
        result["invalid_geoms"] > 0,
        not crs_matches,
    )
    result["status"] = "FAIL" if any(failures) else "PASS"
    result["notes"] = (
        f"rows={result['rows']}; duplicate_ids={result['duplicate_ids']}; "
        f"missing_ids={result['missing_ids']}; empty_geoms={result['empty_geoms']}; "
        f"invalid_geoms={result['invalid_geoms']}; crs={effective_crs}; "
        f"stored_crs={stored_crs}; "
        f"pol_types={json.dumps(result['pol_types'], sort_keys=True)}"
    )
    return result


# --------------------------------------------------------------------------- #
# Loaders
# --------------------------------------------------------------------------- #


def _unlocode_paths(unlocode_glob: str) -> List[str]:
    paths = sorted(glob.glob(unlocode_glob))
    return _require_files(paths, "UN/LOCODE")


def _area_paths(shp_path: str) -> List[str]:
    """Hash every sidecar that can change the parsed shapefile."""
    base, _ = os.path.splitext(shp_path)
    paths = [shp_path]
    for extension in (".dbf", ".shx", ".prj", ".cpg"):
        candidate = base + extension
        if os.path.exists(candidate):
            paths.append(candidate)
    return _require_files(paths, "Marine Regions")


def _needs_reload(
    con: duckdb.DuckDBPyConnection,
    table: str,
    dataset_name: str,
    file_hash: str,
    *,
    force: bool,
) -> bool:
    if force or not _table_exists(con, table) or _table_count(con, table) == 0:
        return True
    metadata = _get_metadata(con, dataset_name)
    return metadata is None or metadata.get("file_hash") != file_hash


def load_ports(
    con: duckdb.DuckDBPyConnection,
    upply_csv: str,
    unlocode_glob: str,
    *,
    force: bool = False,
    log: logging.Logger = LOG,
) -> Dict[str, Any]:
    """Load or refresh ``silver_ports`` from Upply + UN/LOCODE."""
    upply_paths = _require_files([upply_csv], "Upply")
    unlocode_paths = _unlocode_paths(unlocode_glob)
    all_paths = upply_paths + unlocode_paths

    upply_hash = _sha256_files(upply_paths)
    unlocode_hash = _sha256_files(unlocode_paths)
    combined_hash = _sha256_files(all_paths)
    upply_version = f"sha256:{upply_hash[:12]}"
    unlocode_version = f"sha256:{unlocode_hash[:12]}"

    if not _needs_reload(
        con, "silver_ports", DATASET_PORTS, combined_hash, force=force
    ):
        log.info(
            "silver_ports is up to date (sha256:%s); skipping.",
            combined_hash[:12],
        )
        return {
            "status": "skipped",
            "rows": _table_count(con, "silver_ports"),
            "file_hash": combined_hash,
        }

    sql = _render(
        read_sql(PORTS_SQL),
        UPPLY_CSV=upply_csv,
        UNLOCODE_GLOB=unlocode_glob,
        UPPLY_VERSION=upply_version,
        UNLOCODE_VERSION=unlocode_version,
    )
    log.info("Loading silver_ports from Upply + UN/LOCODE ...")
    con.execute(sql)

    validation = validate_ports(con)
    total_size, downloaded_at = _file_stats(all_paths)
    processed_at = _utc_now()

    source_files = [_display_path(path) for path in all_paths]
    source_files_json = json.dumps(source_files)

    # One metadata row per source, plus one for the combined table.
    _upsert_metadata(
        con,
        {
            "dataset_name": DATASET_UPPLY,
            "source": "upply",
            "source_url": UPPLY_URL,
            "source_version": upply_version,
            "source_files": json.dumps([_display_path(path) for path in upply_paths]),
            "file_hash": upply_hash,
            "file_size_bytes": _file_stats(upply_paths)[0],
            "license": UPPLY_LICENSE,
            "attribution": UPPLY_ATTRIBUTION,
            "crs": None,
            "row_count": validation["upply_rows"],
            "downloaded_at": _file_stats(upply_paths)[1],
            "processed_at": processed_at,
            "validation_status": validation["status"],
            "validation_notes": (
                f"source_rows={validation['upply_rows']}; {validation['notes']}"
            ),
            "loaded_at": processed_at,
        },
    )
    _upsert_metadata(
        con,
        {
            "dataset_name": DATASET_UNLOCODE,
            "source": "unlocode",
            "source_url": UNLOCODE_URL,
            "source_version": unlocode_version,
            "source_files": json.dumps(
                [_display_path(path) for path in unlocode_paths]
            ),
            "file_hash": unlocode_hash,
            "file_size_bytes": _file_stats(unlocode_paths)[0],
            "license": UNLOCODE_LICENSE,
            "attribution": UNLOCODE_ATTRIBUTION,
            "crs": None,
            "row_count": validation["unlocode_rows"],
            "downloaded_at": _file_stats(unlocode_paths)[1],
            "processed_at": processed_at,
            "validation_status": validation["status"],
            "validation_notes": (
                f"added_rows={validation['unlocode_rows']} "
                f"(codes not already supplied by Upply); {validation['notes']}"
            ),
            "loaded_at": processed_at,
        },
    )
    _upsert_metadata(
        con,
        {
            "dataset_name": DATASET_PORTS,
            "source": "upply + unlocode",
            "source_url": f"{UPPLY_URL} | {UNLOCODE_URL}",
            "source_version": (
                f"upply:{upply_hash[:12]}+unlocode:{unlocode_hash[:12]}"
            ),
            "source_files": source_files_json,
            "file_hash": combined_hash,
            "file_size_bytes": total_size,
            "license": f"{UPPLY_LICENSE} (Upply); {UNLOCODE_LICENSE} (UN/LOCODE)",
            "attribution": f"{UPPLY_ATTRIBUTION}; {UNLOCODE_ATTRIBUTION}",
            "crs": None,
            "row_count": validation["rows"],
            "downloaded_at": downloaded_at,
            "processed_at": processed_at,
            "validation_status": validation["status"],
            "validation_notes": validation["notes"],
            "loaded_at": processed_at,
        },
    )

    log.info(
        "silver_ports loaded: %d rows (Upply %d, UN/LOCODE %d); validation %s.",
        validation["rows"],
        validation["upply_rows"],
        validation["unlocode_rows"],
        validation["status"],
    )
    return {
        "status": "loaded",
        "rows": validation["rows"],
        "upply_rows": validation["upply_rows"],
        "unlocode_rows": validation["unlocode_rows"],
        "validation": validation,
        "file_hash": combined_hash,
    }


def load_maritime_areas(
    con: duckdb.DuckDBPyConnection,
    areas_shp: str,
    *,
    force: bool = False,
    log: logging.Logger = LOG,
) -> Dict[str, Any]:
    """Load or refresh ``silver_maritime_areas`` from the Marine Regions shapefile."""
    area_paths = _area_paths(areas_shp)
    area_hash = _sha256_files(area_paths)
    area_version = f"eez_land_union_v4_202410+sha256:{area_hash[:12]}"

    if not _needs_reload(
        con, "silver_maritime_areas", DATASET_AREAS, area_hash, force=force
    ):
        log.info(
            "silver_maritime_areas is up to date (sha256:%s); skipping.",
            area_hash[:12],
        )
        return {
            "status": "skipped",
            "rows": _table_count(con, "silver_maritime_areas"),
            "file_hash": area_hash,
        }

    sql = _render(read_sql(AREAS_SQL), AREAS_SHP=areas_shp, AREAS_VERSION=area_version)
    log.info("Loading silver_maritime_areas from %s ...", _display_path(areas_shp))
    con.execute(sql)

    source_crs = _source_crs(con, areas_shp)
    validation = validate_areas(con, expected_crs=source_crs)
    total_size, downloaded_at = _file_stats(area_paths)
    processed_at = _utc_now()

    _upsert_metadata(
        con,
        {
            "dataset_name": DATASET_AREAS,
            "source": "marine_regions",
            "source_url": MARINE_REGIONS_URL,
            "source_version": area_version,
            "source_files": json.dumps(
                [_display_path(path) for path in area_paths]
            ),
            "file_hash": area_hash,
            "file_size_bytes": total_size,
            "license": MARINE_REGIONS_LICENSE,
            "attribution": MARINE_REGIONS_ATTRIBUTION,
            "crs": validation["crs"],
            "row_count": validation["rows"],
            "downloaded_at": downloaded_at,
            "processed_at": processed_at,
            "validation_status": validation["status"],
            "validation_notes": validation["notes"],
            "loaded_at": processed_at,
        },
    )

    log.info(
        "silver_maritime_areas loaded: %d rows; validation %s.",
        validation["rows"],
        validation["status"],
    )
    return {
        "status": "loaded",
        "rows": validation["rows"],
        "validation": validation,
        "file_hash": area_hash,
    }


def rebuild_area_spatial_index(
    con: duckdb.DuckDBPyConnection,
    *,
    log: logging.Logger = LOG,
) -> bool:
    """Drop and recreate the RTREE index on ``silver_maritime_areas``.

    ``17_reference_areas.sql`` replaces the whole table with DELETE + INSERT.
    DuckDB keeps the RTREE correct during those writes, but a large
    delete/insert cycle can leave it bloated.  Rebuilding it after a bulk load
    keeps Phase 5 point-in-polygon lookups fast and guarantees the index
    matches the new rows.

    The rebuild runs inside the caller's transaction, so a failure rolls back
    with the reload.  Returns ``True`` when the index exists afterwards.
    """
    if not _table_exists(con, "silver_maritime_areas"):
        log.warning(
            "silver_maritime_areas does not exist; cannot rebuild its spatial index"
        )
        return False
    # Let a SQL error propagate: the caller's transaction rolls back, restoring
    # the previous index instead of committing a reload with the index dropped.
    con.execute(f"DROP INDEX IF EXISTS {AREA_SPATIAL_INDEX}")
    con.execute(
        f"CREATE INDEX {AREA_SPATIAL_INDEX} "
        "ON silver_maritime_areas USING RTREE (geometry)"
    )
    log.info("Rebuilt spatial index %s", AREA_SPATIAL_INDEX)
    return True


def load_all(
    con: duckdb.DuckDBPyConnection,
    *,
    upply_csv: str,
    unlocode_glob: str,
    areas_shp: str,
    force: bool = False,
    only: str = "all",
    log: logging.Logger = LOG,
) -> Dict[str, Any]:
    """Create the reference schema and load the requested datasets."""
    if only not in ("all", "ports", "areas"):
        raise ValueError(f"Unknown selection {only!r}")

    if not ensure_spatial(con, log=log):
        raise RuntimeError("The DuckDB spatial extension is required for Phase 1")

    result: Dict[str, Any] = {"ports": None, "areas": None}
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(read_sql(SCHEMA_SQL))
        if only in ("all", "ports"):
            result["ports"] = load_ports(
                con, upply_csv, unlocode_glob, force=force, log=log
            )
        if only in ("all", "areas"):
            result["areas"] = load_maritime_areas(
                con, areas_shp, force=force, log=log
            )
            # A bulk reload replaces every row; rebuild the RTREE once the new
            # rows are in place so the index cannot stay bloated or stale.
            if result["areas"].get("status") == "loaded":
                rebuild_area_spatial_index(con, log=log)
        con.execute("COMMIT")
    except BaseException:
        try:
            con.execute("ROLLBACK")
        except Exception:  # pragma: no cover - rollback best effort
            log.exception("Rollback failed")
        raise

    return result


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Load/validate external reference datasets (enrichment Phase 1): "
            "Upply ports, UN/LOCODE supplement and Marine Regions areas."
        )
    )
    parser.add_argument(
        "--db",
        default=os.environ.get("AIS_DB_PATH", settings.DEFAULT_DB_PATH),
        help="Path to the DuckDB warehouse (default: %(default)s).",
    )
    parser.add_argument(
        "--upply-csv",
        default=os.environ.get(
            "AIS_UPPLY_PORTS_CSV", settings.DEFAULT_UPPLY_PORTS_CSV
        ),
        help="Upply seaports CSV (default: %(default)s).",
    )
    parser.add_argument(
        "--unlocode-glob",
        default=os.environ.get("AIS_UNLOCODE_GLOB", settings.DEFAULT_UNLOCODE_GLOB),
        help="UN/LOCODE CodeList CSV glob (default: %(default)s).",
    )
    parser.add_argument(
        "--areas-shp",
        default=os.environ.get(
            "AIS_MARITIME_AREAS_SHP", settings.DEFAULT_MARITIME_AREAS_SHP
        ),
        help="Marine Regions shapefile (default: %(default)s).",
    )
    parser.add_argument(
        "--only",
        choices=("all", "ports", "areas"),
        default="all",
        help="Load only one group of reference data (default: all).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Reload even when the source-file hash is unchanged.",
    )
    parser.add_argument(
        "--load",
        action="store_true",
        help="Load/refresh reference data (the default when --check is absent).",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Validate the existing reference tables and exit (no writes).",
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("AIS_LOG_LEVEL", "INFO"),
        help="Logging level (default: %(default)s).",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    load_dotenv()
    args = _build_parser().parse_args(argv)
    settings.setup_logging(args.log_level.upper())

    db_path = os.path.abspath(args.db)

    if args.check:
        if not os.path.exists(db_path):
            LOG.error("Database not found: %s (run reference.py --load first)", db_path)
            return 2
        try:
            con = duckdb.connect(db_path, read_only=True)
        except duckdb.IOException as exc:
            LOG.error(
                "Cannot open %s read-only: %s\n"
                "If ingest.py is running, stop it first or use the serving copy.",
                db_path,
                exc,
            )
            return 3
        try:
            if not ensure_spatial(con, allow_install=False):
                return 4
            if not _table_exists(con, "silver_ports") or not _table_exists(
                con, "silver_maritime_areas"
            ):
                LOG.error(
                    "Reference tables are missing; run `python reference.py --load`."
                )
                return 4
            ports = validate_ports(con)
            expected_crs = None
            metadata = _get_metadata(con, DATASET_AREAS)
            if metadata:
                expected_crs = metadata.get("crs")
            if not expected_crs:
                expected_crs = _source_crs(con, args.areas_shp)
            areas = validate_areas(con, expected_crs=expected_crs)
            LOG.info("silver_ports: %s | %s", ports["status"], ports["notes"])
            LOG.info(
                "silver_maritime_areas: %s | %s", areas["status"], areas["notes"]
            )
            return 0 if "FAIL" not in (ports["status"], areas["status"]) else 4
        finally:
            con.close()

    try:
        con = duckdb.connect(db_path)
    except duckdb.IOException as exc:
        LOG.error(
            "Cannot open %s for writing: %s\n"
            "DuckDB permits one read-write process at a time. If ingest.py is "
            "running, stop it first.",
            db_path,
            exc,
        )
        return 3

    try:
        result = load_all(
            con,
            upply_csv=args.upply_csv,
            unlocode_glob=args.unlocode_glob,
            areas_shp=args.areas_shp,
            force=args.force,
            only=args.only,
        )
    except FileNotFoundError as exc:
        LOG.error("%s", exc)
        return 2
    except Exception as exc:
        LOG.exception("Reference load failed: %s", exc)
        return 1
    finally:
        con.close()

    for name, summary in result.items():
        if summary is None:
            continue
        status = summary["status"]
        rows = summary.get("rows", 0)
        LOG.info("%s: %s (%d rows)", name, status, rows)
    return 0


if __name__ == "__main__":
    sys.exit(main())
