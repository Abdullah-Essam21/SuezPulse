#!/usr/bin/env python3
"""Offline multi-day, multi-region soak harness for the AIS warehouse.

The daemon is never started and the AIS API key is never read.  Instead this
module generates deterministic synthetic AIS traffic for four real-world
regions (Singapore, Rotterdam, Houston and Shanghai), drives the *same*
Bronze -> Silver -> Gold transform the daemon uses, simulates an ingestion
outage and catch-up, runs a watermark-safe Bronze prune, publishes a serving
artifact, and audits the result with the Phase 9 quality checks and the Phase 10
analytics report.

It also rebuilds the same fixture with a single ``--full-refresh`` transform and
compares the two Gold layers table by table.  The comparison ignores surrogate
keys and wall-clock ``created_at`` columns, so it tests convergence rather than
insertion order.

Everything runs against a temporary database by default.  The live warehouse
path (``AIS_DB_PATH`` / ``data/maritime_prod.duckdb``) and the live serving
artifact are explicitly refused.

Run::

    python soak.py                          # 3 days, 4 regions, temp DB
    python soak.py --days 5 --vessels-per-region 3
    python soak.py --report soak_report.json
    python soak.py --db soak.duckdb --keep   # keep the database for inspection

Exit codes: 0 PASS, 1 a check failed, 2 usage error, 3 unsafe database path.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import random
import shutil
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import duckdb

import analytics
import ingest
import maintenance
import publish
import quality
import reference
import settings
import transform

LOG = logging.getLogger("ais.soak")

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2
EXIT_UNSAFE = 3

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))

# All synthetic timestamps are naive UTC, matching the warehouse convention.
BASE_TS = datetime(2024, 6, 1, 0, 0, 0)

# Real port coordinates, used only as synthetic reference data.  The area
# polygon is deliberately a simple box: the harness is testing the pipeline,
# not Marine Regions geometry.
REGIONS: Dict[str, Dict[str, Any]] = {
    "singapore": {
        "port_code": "SGSIN",
        "port_name": "Singapore",
        "country_code": "SG",
        "latitude": 1.264,
        "longitude": 103.840,
        "area_id": "SOAK-SG",
        "area_name": "Synthetic Singapore approaches",
        "area_iso3": "SGP",
    },
    "rotterdam": {
        "port_code": "NLRTM",
        "port_name": "Rotterdam",
        "country_code": "NL",
        "latitude": 51.955,
        "longitude": 4.140,
        "area_id": "SOAK-NL",
        "area_name": "Synthetic Rotterdam approaches",
        "area_iso3": "NLD",
    },
    "houston": {
        "port_code": "USHOU",
        "port_name": "Houston",
        "country_code": "US",
        "latitude": 29.727,
        "longitude": -95.017,
        "area_id": "SOAK-US",
        "area_name": "Synthetic Houston approaches",
        "area_iso3": "USA",
    },
    "shanghai": {
        "port_code": "CNSHA",
        "port_name": "Shanghai",
        "country_code": "CN",
        "latitude": 31.230,
        "longitude": 121.474,
        "area_id": "SOAK-CN",
        "area_name": "Synthetic Shanghai approaches",
        "area_iso3": "CHN",
    },
}
DEFAULT_REGIONS: Tuple[str, ...] = tuple(REGIONS)

# Four port observations 20 minutes apart (60-minute dwell) followed by four
# one-hour transit observations at 18 knots.  The transit positions are outside
# the default 3 nm port radius, so each day produces one closed port call.
PORT_MINUTES = (0, 20, 40, 60)
PORT_LAT_OFFSETS = (0.000, 0.005, 0.010, 0.015)
TRANSIT_MINUTES = (480, 540, 600, 660)  # 08:00, 09:00, 10:00, 11:00
TRANSIT_LAT_OFFSETS = (0.30, 0.60, 0.90, 1.20)  # 18, 36, 54, 72 nm

SERVING_TABLE_NAMES: Sequence[str] = publish.SERVING_TABLES


class SoakError(RuntimeError):
    """Base class for soak-harness failures."""


class UnsafePathError(SoakError):
    """The requested database path is a live warehouse artifact."""


@dataclass(frozen=True)
class Batch:
    """One timestamp's worth of Bronze rows, across every region."""

    received_at: datetime
    rows: Tuple[Tuple[datetime, str, str], ...]


@dataclass(frozen=True)
class RegionSpec:
    name: str
    port_code: str
    port_name: str
    country_code: str
    latitude: float
    longitude: float
    area_id: str
    area_name: str
    area_iso3: str


# --------------------------------------------------------------------------- #
# Safety
# --------------------------------------------------------------------------- #


def _project_path(path: str) -> str:
    """Resolve a possibly-relative path against the project root."""
    if os.path.isabs(path):
        return os.path.abspath(path)
    return os.path.abspath(os.path.join(PROJECT_ROOT, path))


def protected_paths() -> Tuple[str, ...]:
    """Return the live warehouse/serving paths that the soak must never open."""
    candidates: List[str] = [
        _project_path(settings.DEFAULT_DB_PATH),
        _project_path(settings.DEFAULT_SERVING_DB),
    ]
    for env_name in ("AIS_DB_PATH", "AIS_SERVING_DB"):
        value = os.environ.get(env_name)
        if value:
            candidates.append(_project_path(value))
    return tuple(dict.fromkeys(candidates))


def assert_safe_path(path: str) -> str:
    """Return the absolute path, or raise when it is a live artifact."""
    target = os.path.abspath(path)
    for protected in protected_paths():
        if os.path.normcase(target) == os.path.normcase(protected):
            raise UnsafePathError(
                f"refusing to use the live warehouse artifact: {target}"
            )
    return target


# --------------------------------------------------------------------------- #
# Synthetic fixture
# --------------------------------------------------------------------------- #


def _resolve_regions(regions: Optional[Iterable[str]]) -> Tuple[RegionSpec, ...]:
    names = tuple(regions) if regions else DEFAULT_REGIONS
    if not names:
        raise ValueError("at least one region is required")
    specs: List[RegionSpec] = []
    seen: set[str] = set()
    for raw in names:
        name = raw.strip().lower()
        if not name:
            continue
        if name not in REGIONS:
            raise ValueError(
                f"unknown region {raw!r}; choose from {', '.join(DEFAULT_REGIONS)}"
            )
        if name in seen:
            continue
        seen.add(name)
        data = REGIONS[name]
        specs.append(
            RegionSpec(
                name=name,
                port_code=data["port_code"],
                port_name=data["port_name"],
                country_code=data["country_code"],
                latitude=float(data["latitude"]),
                longitude=float(data["longitude"]),
                area_id=data["area_id"],
                area_name=data["area_name"],
                area_iso3=data["area_iso3"],
            )
        )
    return tuple(specs)


def _meta(
    mmsi: int,
    name: str,
    latitude: float,
    longitude: float,
    received_at: datetime,
) -> Dict[str, Any]:
    return {
        "MMSI": mmsi,
        "MMSI_String": str(mmsi),
        "ShipName": name,
        "latitude": latitude,
        "longitude": longitude,
        # Go's time.String() layout, the shape aisstream sends.
        "time_utc": received_at.strftime("%Y-%m-%d %H:%M:%S.000000000 +0000 UTC"),
    }


def _position_payload(
    *,
    mmsi: int,
    name: str,
    latitude: float,
    longitude: float,
    received_at: datetime,
    speed: float,
    course: float,
    class_b: bool,
) -> Tuple[str, str]:
    meta = _meta(mmsi, name, latitude, longitude, received_at)
    body = {
        "UserID": mmsi,
        "MessageID": 18 if class_b else 1,
        "Latitude": latitude,
        "Longitude": longitude,
        "Sog": speed,
        "Cog": course,
        "TrueHeading": int(course) % 360,
        "Timestamp": received_at.second,
        "PositionAccuracy": True,
        "Raim": False,
    }
    if class_b:
        body.update({"AssignedMode": False, "Dte": False})
        message_type = "StandardClassBPositionReport"
        message = {message_type: body}
    else:
        body.update(
            {
                "NavigationalStatus": 0,
                "RateOfTurn": 0,
            }
        )
        message_type = "PositionReport"
        message = {message_type: body}
    payload = {
        "MessageType": message_type,
        "MetaData": meta,
        "Message": message,
    }
    return (
        message_type,
        json.dumps(payload, sort_keys=True, separators=(",", ":")),
    )


def _class_a_static_payload(
    *,
    mmsi: int,
    name: str,
    call_sign: str,
    destination: str,
    received_at: datetime,
) -> Tuple[str, str]:
    message = {
        "ShipStaticData": {
            "UserID": mmsi,
            "MessageID": 5,
            "ImoNumber": 9000000 + (mmsi % 100000),
            "CallSign": call_sign,
            "Name": name,
            "Type": 70,
            "Dimension": {"A": 120, "B": 40, "C": 15, "D": 15},
            "MaximumStaticDraught": 12.5,
            "Destination": destination,
            "Eta": {"Month": 6, "Day": 15, "Hour": 12, "Minute": 0},
        }
    }
    payload = {
        "MessageType": "ShipStaticData",
        "MetaData": _meta(
            mmsi,
            name,
            REGIONS["singapore"]["latitude"],
            REGIONS["singapore"]["longitude"],
            received_at,
        ),
        "Message": message,
    }
    return "ShipStaticData", json.dumps(
        payload, sort_keys=True, separators=(",", ":")
    )


def _class_b_static_payload(
    *,
    mmsi: int,
    name: str,
    call_sign: str,
    received_at: datetime,
) -> Tuple[str, str]:
    message = {
        "StaticDataReport": {
            "UserID": mmsi,
            "MessageID": 24,
            "PartNumber": True,
            "ReportA": {"Valid": True, "Name": name},
            "ReportB": {
                "Valid": True,
                "CallSign": call_sign,
                "ShipType": 70,
                "Dimension": {"A": 30, "B": 10, "C": 5, "D": 5},
            },
        }
    }
    payload = {
        "MessageType": "StaticDataReport",
        "MetaData": _meta(
            mmsi,
            name,
            REGIONS["singapore"]["latitude"],
            REGIONS["singapore"]["longitude"],
            received_at,
        ),
        "Message": message,
    }
    return "StaticDataReport", json.dumps(
        payload, sort_keys=True, separators=(",", ":")
    )


def _vessel_identity(
    region_index: int, vessel_index: int, region: RegionSpec
) -> Tuple[int, str, str, bool]:
    """Return ``(mmsi, name, call_sign, is_class_b)`` for one vessel."""
    mmsi = 200_000_000 + region_index * 1000 + vessel_index
    label = region.name.upper()
    name = f"SOAK {label} {vessel_index + 1}"
    call_sign = f"S{region_index}{vessel_index}K"
    return mmsi, name, call_sign, vessel_index % 2 == 1


def _destination_for_day(
    region_index: int, day: int, regions: Sequence[RegionSpec]
) -> str:
    """Alternate the reported destination to exercise MATCHED/UNMATCHED."""
    if day % 2 == 0:
        return regions[region_index].port_code
    return regions[(region_index + 1) % len(regions)].port_code


def build_batches(
    *,
    days: int,
    regions: Sequence[RegionSpec],
    vessels_per_region: int,
    seed: int,
) -> List[Batch]:
    """Build the deterministic synthetic Bronze timeline.

    Each region gets ``vessels_per_region`` vessels.  Odd-indexed vessels use
    Class B position/static messages; even-indexed vessels use Class A.  Every
    vessel performs one port call per day and one fast transit, so the fixture
    exercises both transponder classes, all four activity bands, port calls,
    destination matching and signal gaps.
    """
    if days <= 0:
        raise ValueError("days must be > 0")
    if vessels_per_region <= 0:
        raise ValueError("vessels_per_region must be > 0")

    rng = random.Random(seed)
    by_ts: Dict[datetime, List[Tuple[datetime, str, str]]] = {}

    def add(received_at: datetime, message_type: str, payload: str) -> None:
        by_ts.setdefault(received_at, []).append(
            (received_at, message_type, payload)
        )

    for day in range(days):
        day_start = BASE_TS + timedelta(days=day)
        for region_index, region in enumerate(regions):
            for vessel_index in range(vessels_per_region):
                mmsi, name, call_sign, is_class_b = _vessel_identity(
                    region_index, vessel_index, region
                )
                # A tiny deterministic lateral offset keeps vessels from
                # stacking exactly on top of one another.
                lateral = rng.uniform(-0.002, 0.002)
                destination = _destination_for_day(region_index, day, regions)

                if not is_class_b:
                    static_ts = day_start + timedelta(hours=5)
                    message_type, payload = _class_a_static_payload(
                        mmsi=mmsi,
                        name=name,
                        call_sign=call_sign,
                        destination=destination,
                        received_at=static_ts,
                    )
                    add(static_ts, message_type, payload)
                else:
                    static_ts = day_start + timedelta(hours=5)
                    message_type, payload = _class_b_static_payload(
                        mmsi=mmsi,
                        name=name,
                        call_sign=call_sign,
                        received_at=static_ts,
                    )
                    add(static_ts, message_type, payload)

                for minute, lat_offset in zip(PORT_MINUTES, PORT_LAT_OFFSETS):
                    ts = day_start + timedelta(minutes=minute + 6 * 60)
                    message_type, payload = _position_payload(
                        mmsi=mmsi,
                        name=name,
                        latitude=region.latitude + lat_offset,
                        longitude=region.longitude + lateral,
                        received_at=ts,
                        speed=0.2,
                        course=0.0,
                        class_b=is_class_b,
                    )
                    add(ts, message_type, payload)

                for minute, lat_offset in zip(
                    TRANSIT_MINUTES, TRANSIT_LAT_OFFSETS
                ):
                    ts = day_start + timedelta(minutes=minute)
                    message_type, payload = _position_payload(
                        mmsi=mmsi,
                        name=name,
                        latitude=region.latitude + lat_offset,
                        longitude=region.longitude + lateral,
                        received_at=ts,
                        speed=18.0,
                        course=0.0,
                        class_b=is_class_b,
                    )
                    add(ts, message_type, payload)

    return [
        Batch(received_at=ts, rows=tuple(rows))
        for ts, rows in sorted(by_ts.items())
    ]


def build_catch_up_batch(
    *,
    days: int,
    regions: Sequence[RegionSpec],
    vessels_per_region: int,
    seed: int,
) -> Batch:
    """Build one position-only batch that arrives after the last transform.

    The soak inserts this batch and then prunes *without* transforming it, so
    the prune has genuinely unprocessed Bronze to protect.
    """
    rng = random.Random(seed + 1)
    received_at = BASE_TS + timedelta(days=days, hours=12)
    rows: List[Tuple[datetime, str, str]] = []
    for region_index, region in enumerate(regions):
        for vessel_index in range(vessels_per_region):
            mmsi, name, _, is_class_b = _vessel_identity(
                region_index, vessel_index, region
            )
            lateral = rng.uniform(-0.002, 0.002)
            message_type, payload = _position_payload(
                mmsi=mmsi,
                name=name,
                latitude=region.latitude + 0.60,
                longitude=region.longitude + lateral,
                received_at=received_at,
                speed=18.0,
                course=0.0,
                class_b=is_class_b,
            )
            rows.append((received_at, message_type, payload))
    return Batch(received_at=received_at, rows=tuple(rows))


# --------------------------------------------------------------------------- #
# Database setup
# --------------------------------------------------------------------------- #


_PORTS_DDL = """
CREATE TABLE IF NOT EXISTS silver_ports (
    port_code      VARCHAR PRIMARY KEY,
    port_name      VARCHAR,
    country_code   VARCHAR,
    zone_code      VARCHAR,
    latitude       DOUBLE NOT NULL,
    longitude      DOUBLE NOT NULL,
    source         VARCHAR NOT NULL,
    source_version VARCHAR,
    source_file    VARCHAR,
    loaded_at      TIMESTAMP,
    CHECK (regexp_matches(port_code, '^[A-Z]{2}[A-Z0-9]{3}$')),
    CHECK (latitude  BETWEEN -90.0  AND 90.0),
    CHECK (longitude BETWEEN -180.0 AND 180.0)
)
"""


def _create_bronze(db_path: str) -> None:
    """Create the Bronze schema using the daemon's own writer."""
    writer = ingest.DuckDBWriter(db_path)
    writer.open()
    writer.close()


def _create_reference(
    con: duckdb.DuckDBPyConnection,
    regions: Sequence[RegionSpec],
    *,
    with_maritime_areas: bool,
    loaded_at: datetime,
) -> bool:
    """Create and populate synthetic ``silver_ports`` / ``silver_maritime_areas``.

    Returns ``True`` when the optional maritime-area tables are available.  The
    spatial extension is never installed from this harness; if it is missing the
    area half of the fixture is skipped rather than making the soak depend on
    network access.
    """
    spatial = reference.ensure_spatial(con, allow_install=False, log=LOG)
    if spatial:
        con.execute(transform.read_sql("15_reference_schema.sql"))
    else:
        LOG.warning(
            "DuckDB spatial extension is not installed; maritime-area checks "
            "will be skipped"
        )
        con.execute(_PORTS_DDL)

    con.executemany(
        """
        INSERT INTO silver_ports
            (port_code, port_name, country_code, zone_code, latitude, longitude,
             source, source_version, source_file, loaded_at)
        VALUES (?, ?, ?, NULL, ?, ?, 'synthetic', 'soak-v1', 'soak.py', ?)
        """,
        [
            (
                region.port_code,
                region.port_name,
                region.country_code,
                region.latitude,
                region.longitude,
                loaded_at,
            )
            for region in regions
        ],
    )

    if not (spatial and with_maritime_areas):
        return False

    area_rows = []
    for region in regions:
        min_lat = region.latitude - 0.5
        max_lat = region.latitude + 1.5
        min_lon = region.longitude - 1.0
        max_lon = region.longitude + 1.0
        wkt = (
            f"POLYGON(({min_lon} {min_lat}, {max_lon} {min_lat}, "
            f"{max_lon} {max_lat}, {min_lon} {max_lat}, "
            f"{min_lon} {min_lat}))"
        )
        area_rows.append(
            (
                region.area_id,
                region.area_name,
                region.area_name,
                region.area_iso3,
                region.area_name,
                region.area_iso3,
                "Synthetic test area",
                1000,
                region.latitude,
                region.longitude,
                wkt,
                loaded_at,
            )
        )
    con.executemany(
        """
        INSERT INTO silver_maritime_areas
            (source_area_id, area_name, ogc_fid, territory_name, territory_iso3,
             sovereign_name, sovereign_iso3, pol_type, area_km2,
             centroid_lat, centroid_lon, geometry, source, source_version,
             source_file, loaded_at)
        VALUES (?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ST_GeomFromText(?::VARCHAR),
                'synthetic', 'soak-v1', 'soak.py', ?)
        """,
        area_rows,
    )
    return True


def _insert_batches(con: duckdb.DuckDBPyConnection, batches: Sequence[Batch]) -> int:
    rows = [row for batch in batches for row in batch.rows]
    if not rows:
        return 0
    con.execute("BEGIN TRANSACTION")
    try:
        con.executemany(
            "INSERT INTO raw_ais_stream "
            "(received_at, message_type, raw_json) VALUES (?, ?, ?::JSON)",
            rows,
        )
        con.execute("COMMIT")
    except BaseException:
        try:
            con.execute("ROLLBACK")
        except Exception:  # pragma: no cover - rollback best effort
            pass
        raise
    return len(rows)


def _group_batches(
    batches: Sequence[Batch], *, days: int, cycles_per_day: int
) -> List[List[Batch]]:
    if not batches:
        return []
    target = max(1, days * cycles_per_day)
    count = min(target, len(batches))
    groups: List[List[Batch]] = []
    for index in range(count):
        start = index * len(batches) // count
        end = (index + 1) * len(batches) // count
        if start != end:
            groups.append(list(batches[start:end]))
    return groups


# --------------------------------------------------------------------------- #
# Comparison
# --------------------------------------------------------------------------- #


def _fingerprint(
    con: duckdb.DuckDBPyConnection, sql: str
) -> Dict[str, Any]:
    row = con.execute(
        f"""
        SELECT count(*) AS row_count,
               md5(coalesce(string_agg(h, '' ORDER BY h), '')) AS fingerprint
        FROM (
            SELECT md5(r::VARCHAR) AS h
            FROM ({sql}) AS r
        )
        """
    ).fetchone()
    return {"rows": int(row[0]), "fingerprint": row[1]}


COMPARISON_SQL: Dict[str, str] = {
    "dim_vessel": """
        SELECT mmsi, imo, vessel_name, call_sign, vessel_type_code,
               length_meters, width_meters, updated_at, destination,
               eta_resolved_at, draught_meters, voyage_updated_at
        FROM dim_vessel
    """,
    "dim_port": """
        SELECT port_code, port_name, country_code, zone_code, latitude,
               longitude, source, source_version, source_loaded_at,
               effective_from, effective_to, is_current
        FROM dim_port
    """,
    "dim_maritime_area": """
        SELECT source_area_id, area_name, country_code, territory_name,
               sovereign_name, sovereign_iso3, pol_type, area_km2,
               centroid_lat, centroid_lon, source, source_version,
               source_loaded_at, effective_from, effective_to, is_current
        FROM dim_maritime_area
    """,
    "dim_date": """
        SELECT date_key, date, year, quarter, month, month_name, week,
               day_of_month, day_of_week, day_name, is_weekend
        FROM dim_date
    """,
    "dim_aid_to_navigation": """
        SELECT mmsi, name, name_extension, aton_type_code, type_code,
               epfd_fix_type, latitude, longitude, position_accuracy,
               length_meters, width_meters, off_position, virtual_aton,
               updated_at
        FROM dim_aid_to_navigation
    """,
    "fact_position_reports": """
        SELECT f.mmsi, f.timestamp_utc, f.latitude, f.longitude,
               f.speed_over_ground, f.course_over_ground, f.true_heading,
               f.navigational_status_code, f.transponder_class,
               f.position_source, f.previous_timestamp_utc,
               f.previous_latitude, f.previous_longitude, f.elapsed_seconds,
               f.distance_from_previous_nm, f.calculated_speed_knots,
               f.speed_difference_knots, f.course_change_degrees,
               f.is_signal_gap, f.is_invalid_movement,
               p.port_code AS port_code, f.distance_to_port_nm,
               f.within_port_radius, a.source_area_id AS maritime_area_id
        FROM fact_position_reports f
        LEFT JOIN dim_port p ON p.port_key = f.port_key
        LEFT JOIN dim_maritime_area a
               ON a.maritime_area_key = f.maritime_area_key
    """,
    "fact_voyage_updates": """
        SELECT mmsi, reported_at, destination, eta_month, eta_day, eta_hour,
               eta_minute, eta_resolved_at, draught_meters, imo, received_at
        FROM fact_voyage_updates
    """,
    "fact_vessel_activity": """
        SELECT mmsi, activity_start_timestamp, activity_end_timestamp,
               activity_state, start_latitude, start_longitude, end_latitude,
               end_longitude, duration_minutes, distance_nm,
               average_speed_knots, max_speed_knots, position_count,
               signal_gap_count
        FROM fact_vessel_activity
    """,
    "fact_port_calls": """
        SELECT c.mmsi, p.port_code AS port_code, c.arrival_timestamp,
               c.departure_timestamp, c.duration_minutes,
               c.arrival_latitude, c.arrival_longitude,
               c.departure_latitude, c.departure_longitude,
               c.minimum_distance_to_port_nm, c.positions_inside_port,
               c.average_speed_knots, c.maximum_speed_knots,
               c.detection_method, c.confidence_level, c.is_open,
               c.destination_match_status
        FROM fact_port_calls c
        LEFT JOIN dim_port p ON p.port_key = c.port_key
    """,
    "fact_daily_vessel_activity": """
        SELECT date_key, mmsi, position_count, distance_traveled_nm,
               moving_minutes, stationary_minutes, slow_movement_minutes,
               high_speed_minutes, signal_gap_minutes, port_calls_count,
               unique_ports_visited, average_speed_knots, maximum_speed_knots
        FROM fact_daily_vessel_activity
    """,
}


def compare_databases(
    left: duckdb.DuckDBPyConnection,
    right: duckdb.DuckDBPyConnection,
) -> Dict[str, Any]:
    """Compare the business content of two Gold layers, ignoring surrogate keys."""
    tables: Dict[str, Any] = {}
    for name, sql in COMPARISON_SQL.items():
        try:
            left_value = _fingerprint(left, sql)
            right_value = _fingerprint(right, sql)
            tables[name] = {
                "match": left_value == right_value,
                "incremental": left_value,
                "full_refresh": right_value,
            }
        except Exception as exc:  # pragma: no cover - schema drift is a failure
            tables[name] = {
                "match": False,
                "error": f"{type(exc).__name__}: {exc}",
            }
    return {
        "all_match": all(item.get("match") for item in tables.values()),
        "tables": tables,
    }


# --------------------------------------------------------------------------- #
# Soak
# --------------------------------------------------------------------------- #


def _watermark(con: duckdb.DuckDBPyConnection) -> Optional[datetime]:
    row = con.execute(
        "SELECT last_received_at FROM transform_state WHERE pipeline = ?",
        [transform.PIPELINE_NAME],
    ).fetchone()
    return None if row is None else row[0]


def _count(con: duckdb.DuckDBPyConnection, table: str) -> int:
    return int(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])


def _scalar(con: duckdb.DuckDBPyConnection, sql: str) -> Any:
    return con.execute(sql).fetchone()[0]


def _quality_summary(report: Dict[str, Any]) -> Dict[str, Any]:
    summary = report.get("summary", {})
    checks = report.get("checks", [])
    return {
        "status": report.get("status"),
        "notes": report.get("notes"),
        "failed": int(summary.get("failed", 0)),
        "warned": int(summary.get("warned", 0)),
        "skipped": int(summary.get("skipped", 0)),
        "failed_checks": [
            r["name"] for r in checks if r.get("status") == "FAIL"
        ],
        "warned_checks": [
            r["name"] for r in checks if r.get("status") == "WARN"
        ],
    }


def _analytics_summary(report: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "status": report.get("status"),
        "notes": report.get("notes"),
        "summary": report.get("summary"),
    }


def _publish_and_verify(
    con: duckdb.DuckDBPyConnection,
    *,
    mode: str,
    duckdb_path: str,
    parquet_dir: str,
) -> Dict[str, Any]:
    if mode == publish.MODE_NONE:
        return {"mode": mode, "skipped": True, "ok": True}

    artifact = publish.publish(
        con,
        mode,
        duckdb_path=duckdb_path,
        parquet_dir=parquet_dir,
        log=LOG,
    )
    result: Dict[str, Any] = {
        "mode": mode,
        "artifact": artifact,
        "skipped": False,
        "ok": True,
    }

    if mode in (publish.MODE_DUCKDB, publish.MODE_BOTH):
        counts: Dict[str, int] = {}
        try:
            serving = duckdb.connect(duckdb_path, read_only=True)
            try:
                for table in SERVING_TABLE_NAMES:
                    counts[table] = int(
                        serving.execute(
                            f"SELECT count(*) FROM {table}"
                        ).fetchone()[0]
                    )
            finally:
                serving.close()
        except Exception as exc:  # pragma: no cover - publish failure path
            result["ok"] = False
            result["error"] = f"{type(exc).__name__}: {exc}"
            return result
        warehouse_counts = {
            table: _count(con, table) for table in SERVING_TABLE_NAMES
        }
        result["serving_counts"] = counts
        result["warehouse_counts"] = warehouse_counts
        result["ok"] = counts == warehouse_counts
        if not result["ok"]:
            result["error"] = "serving row counts differ from the warehouse"

    if mode in (publish.MODE_PARQUET, publish.MODE_BOTH):
        files = {
            table: os.path.join(parquet_dir, f"{table}.parquet")
            for table in SERVING_TABLE_NAMES
        }
        missing = [name for name, path in files.items() if not os.path.exists(path)]
        result["parquet_files"] = files
        if missing:
            result["ok"] = False
            result["error"] = f"missing Parquet files: {', '.join(missing)}"
    return result


def _run_cycle(
    con: duckdb.DuckDBPyConnection,
    batches: Sequence[Batch],
    *,
    index: int,
    kind: str,
    date_dim_start: date,
    date_dim_end: date,
) -> Dict[str, Any]:
    started = time.perf_counter()
    inserted = _insert_batches(con, batches)
    inserted_at = time.perf_counter()
    result = transform.run_transform(
        con,
        date_dim_start=date_dim_start,
        date_dim_end=date_dim_end,
        log=LOG,
    )
    finished = time.perf_counter()
    return {
        "index": index,
        "kind": kind,
        "batches": len(batches),
        "rows_inserted": inserted,
        "status": result.get("status"),
        "from_ts": result.get("from_ts"),
        "to_ts": result.get("to_ts"),
        "insert_seconds": round(inserted_at - started, 4),
        "transform_seconds": round(finished - inserted_at, 4),
    }


def _resolve_outage_cycle(value: Optional[int], cycle_count: int) -> int:
    if cycle_count == 0:
        return -1
    if value is None:
        return min(cycle_count - 1, cycle_count // 3)
    if value < 0:
        return -1
    if value >= cycle_count:
        raise ValueError(
            f"outage cycle {value} is outside 0..{cycle_count - 1}"
        )
    return value


def run_soak(
    db_path: str,
    *,
    days: int = 3,
    regions: Optional[Iterable[str]] = None,
    vessels_per_region: int = 2,
    cycles_per_day: int = 3,
    seed: int = 20260101,
    outage_cycle: Optional[int] = None,
    prune_days: float = 1.0,
    publish_mode: str = publish.MODE_DUCKDB,
    with_maritime_areas: bool = True,
    compare_full_refresh: bool = True,
    overwrite: bool = False,
    now: Optional[datetime] = None,
    log: logging.Logger = LOG,
) -> Dict[str, Any]:
    """Run the offline soak and return a JSON-serialisable report."""
    if days <= 0:
        raise ValueError("days must be > 0")
    if vessels_per_region <= 0:
        raise ValueError("vessels-per-region must be > 0")
    if cycles_per_day <= 0:
        raise ValueError("cycles-per-day must be > 0")
    if not math.isfinite(prune_days) or prune_days <= 0:
        raise ValueError("prune-days must be a finite number > 0")
    if publish_mode not in (
        publish.MODE_NONE,
        publish.MODE_DUCKDB,
        publish.MODE_PARQUET,
        publish.MODE_BOTH,
    ):
        raise ValueError(f"unknown publish mode: {publish_mode}")

    db_path = assert_safe_path(db_path)
    if os.path.exists(db_path):
        if not overwrite:
            raise FileExistsError(
                f"{db_path} already exists; pass overwrite=True/--overwrite"
            )
        for suffix in ("", ".wal"):
            target = db_path + suffix
            if os.path.exists(target):
                os.remove(target)

    region_specs = _resolve_regions(regions)
    started = time.perf_counter()
    report: Dict[str, Any] = {
        "status": "FAIL",
        "database": db_path,
        "config": {
            "days": days,
            "regions": [r.name for r in region_specs],
            "vessels_per_region": vessels_per_region,
            "cycles_per_day": cycles_per_day,
            "seed": seed,
            "prune_days": prune_days,
            "publish_mode": publish_mode,
            "with_maritime_areas": with_maritime_areas,
            "compare_full_refresh": compare_full_refresh,
        },
        "criteria": [],
        "cycles": [],
        "warnings": [],
        "errors": [],
    }

    def criterion(name: str, ok: bool, detail: str) -> None:
        report["criteria"].append({"name": name, "ok": bool(ok), "detail": detail})

    con: Optional[duckdb.DuckDBPyConnection] = None
    try:
        _create_bronze(db_path)
        con = duckdb.connect(db_path)
        loaded_at = BASE_TS - timedelta(days=1)
        areas_ready = _create_reference(
            con,
            region_specs,
            with_maritime_areas=with_maritime_areas,
            loaded_at=loaded_at,
        )

        batches = build_batches(
            days=days,
            regions=region_specs,
            vessels_per_region=vessels_per_region,
            seed=seed,
        )
        catch_up = build_catch_up_batch(
            days=days,
            regions=region_specs,
            vessels_per_region=vessels_per_region,
            seed=seed,
        )
        groups = _group_batches(
            batches, days=days, cycles_per_day=cycles_per_day
        )
        outage = _resolve_outage_cycle(outage_cycle, len(groups))
        report["config"]["outage_cycle"] = outage

        date_dim_start = (BASE_TS - timedelta(days=1)).date()
        date_dim_end = (BASE_TS + timedelta(days=days + 1)).date()

        pending: List[Batch] = []
        cycle_index = 0
        for index, group in enumerate(groups):
            if index == outage:
                pending.extend(group)
                report["cycles"].append(
                    _run_cycle(
                        con,
                        [],
                        index=cycle_index,
                        kind="outage",
                        date_dim_start=date_dim_start,
                        date_dim_end=date_dim_end,
                    )
                )
                cycle_index += 1
                continue
            to_insert = pending + group
            was_catch_up = bool(pending)
            pending = []
            report["cycles"].append(
                _run_cycle(
                    con,
                    to_insert,
                    index=cycle_index,
                    kind="catch_up" if was_catch_up else "normal",
                    date_dim_start=date_dim_start,
                    date_dim_end=date_dim_end,
                )
            )
            cycle_index += 1

        if pending:
            report["cycles"].append(
                _run_cycle(
                    con,
                    pending,
                    index=cycle_index,
                    kind="catch_up",
                    date_dim_start=date_dim_start,
                    date_dim_end=date_dim_end,
                )
            )

        cycle_errors = [
            c for c in report["cycles"] if c["status"] not in ("ok", "no_bronze")
        ]
        criterion(
            "transform_cycles",
            not cycle_errors,
            f"{len(report['cycles'])} cycles, {len(cycle_errors)} failed",
        )
        outage_cycles = [c for c in report["cycles"] if c["kind"] == "outage"]
        catch_up_cycles = [c for c in report["cycles"] if c["kind"] == "catch_up"]
        criterion(
            "outage_recovery",
            outage < 0 or (bool(outage_cycles) and bool(catch_up_cycles)),
            "outage cycle followed by a catch-up cycle"
            if outage >= 0
            else "outage simulation disabled",
        )

        expected_bronze = sum(len(batch.rows) for batch in batches)
        bronze_before_prune = _count(con, "raw_ais_stream")
        criterion(
            "bronze_fixture_inserted",
            bronze_before_prune == expected_bronze,
            f"{bronze_before_prune} of {expected_bronze} fixture rows inserted",
        )
        dlq_rows = _count(con, "dead_letter_queue")
        criterion(
            "dead_letter_queue_empty",
            dlq_rows == 0,
            f"{dlq_rows} dead-letter rows",
        )

        expected_positions = sum(
            1
            for batch in batches
            for row in batch.rows
            if row[1] in ("PositionReport", "StandardClassBPositionReport")
        )
        positions_before_catch_up = _count(con, "fact_position_reports")
        criterion(
            "position_facts_before_catch_up",
            positions_before_catch_up == expected_positions,
            f"{positions_before_catch_up} of {expected_positions} position facts",
        )

        # The catch-up batch is inserted but deliberately NOT transformed yet.
        _insert_batches(con, [catch_up])
        watermark_before = _watermark(con)
        unprocessed_ts = catch_up.received_at
        bronze_before = _count(con, "raw_ais_stream")
        plan = maintenance.plan_prune(
            con,
            prune_days,
            now=now
            or (unprocessed_ts + timedelta(days=1)),
        )
        pruned = maintenance.apply_prune(con, plan)
        maintenance.checkpoint(con)
        bronze_after = _count(con, "raw_ais_stream")
        preserved_unprocessed = int(
            con.execute(
                "SELECT count(*) FROM raw_ais_stream WHERE received_at = ?",
                [unprocessed_ts],
            ).fetchone()[0]
        )
        watermark_after_prune = _watermark(con)
        prune_ok = (
            plan["status"] == "ready"
            and plan["clamped"]
            and pruned == bronze_before - bronze_after
            and preserved_unprocessed == len(catch_up.rows)
            and watermark_after_prune == watermark_before
            and watermark_before is not None
            and watermark_before < unprocessed_ts
        )
        criterion(
            "prune_watermark_safe",
            prune_ok,
            (
                f"deleted {pruned} rows, kept {preserved_unprocessed} "
                f"unprocessed rows, watermark "
                f"{watermark_before} -> {watermark_after_prune}, "
                f"clamped={plan['clamped']}"
            ),
        )
        report["prune"] = {
            "plan": plan,
            "deleted": pruned,
            "bronze_before": bronze_before,
            "bronze_after": bronze_after,
            "preserved_unprocessed": preserved_unprocessed,
            "watermark_before": watermark_before,
            "watermark_after": watermark_after_prune,
        }

        final_result = transform.run_transform(
            con,
            date_dim_start=date_dim_start,
            date_dim_end=date_dim_end,
            log=LOG,
        )
        watermark_final = _watermark(con)
        expected_total_positions = expected_positions + sum(
            1
            for row in catch_up.rows
            if row[1] in ("PositionReport", "StandardClassBPositionReport")
        )
        final_positions = _count(con, "fact_position_reports")
        catch_up_ok = (
            final_result.get("status") == "ok"
            and watermark_final == unprocessed_ts
            and final_positions == expected_total_positions
        )
        criterion(
            "catch_up_processed",
            catch_up_ok,
            (
                f"watermark={watermark_final}, "
                f"position facts={final_positions} of "
                f"{expected_total_positions}"
            ),
        )
        report["final_transform"] = {
            "status": final_result.get("status"),
            "from_ts": final_result.get("from_ts"),
            "to_ts": final_result.get("to_ts"),
            "watermark": watermark_final,
        }

        quality_report = quality.run_checks(con)
        report["quality"] = _quality_summary(quality_report)
        criterion(
            "quality_no_failures",
            quality_report.get("status") != quality.FAIL,
            f"quality status={quality_report.get('status')}",
        )

        analytics_report = analytics.run_analytics(con, limit=5)
        report["analytics"] = _analytics_summary(analytics_report)
        criterion(
            "analytics_ran",
            analytics_report.get("status") in (
                analytics.PASS,
                analytics.PARTIAL,
            ),
            f"analytics status={analytics_report.get('status')}",
        )

        port_calls = _count(con, "fact_port_calls")
        region_codes = [region.port_code for region in region_specs]
        calls_by_region = {
            code: int(
                con.execute(
                    """
                    SELECT count(*)
                    FROM fact_port_calls c
                    JOIN dim_port p ON p.port_key = c.port_key
                    WHERE p.port_code = ?
                    """,
                    [code],
                ).fetchone()[0]
            )
            for code in region_codes
        }
        expected_calls = len(region_specs) * vessels_per_region * days
        criterion(
            "port_calls_detected",
            port_calls == expected_calls,
            f"{port_calls} port calls, expected {expected_calls}",
        )
        criterion(
            "port_calls_all_regions",
            all(value > 0 for value in calls_by_region.values()),
            ", ".join(f"{code}={value}" for code, value in calls_by_region.items()),
        )
        report["port_calls"] = {
            "total": port_calls,
            "expected": expected_calls,
            "by_region": calls_by_region,
        }

        if with_maritime_areas and areas_ready:
            assigned = int(
                con.execute(
                    "SELECT count(*) FROM fact_position_reports "
                    "WHERE maritime_area_key IS NOT NULL"
                ).fetchone()[0]
            )
            criterion(
                "maritime_areas_assigned",
                assigned == final_positions,
                f"{assigned} of {final_positions} position facts assigned",
            )
            report["maritime_areas"] = {
                "assigned": assigned,
                "positions": final_positions,
            }
        else:
            criterion(
                "maritime_areas_assigned",
                True,
                "skipped (spatial extension unavailable or areas disabled)",
            )
            report["maritime_areas"] = {"skipped": True}

        serving_dir = os.path.join(os.path.dirname(db_path), "serving")
        publish_report = _publish_and_verify(
            con,
            mode=publish_mode,
            duckdb_path=os.path.join(serving_dir, "maritime_serving.duckdb"),
            parquet_dir=os.path.join(serving_dir, "parquet"),
        )
        report["publish"] = publish_report
        criterion(
            "publish_artifact",
            publish_report["ok"],
            publish_report.get("error", "serving artifact verified"),
        )

        comparison: Optional[Dict[str, Any]] = None
        if compare_full_refresh:
            comparison = _run_full_refresh_comparison(
                all_batches=batches + [catch_up],
                region_specs=region_specs,
                with_maritime_areas=with_maritime_areas,
                loaded_at=loaded_at,
                date_dim_start=date_dim_start,
                date_dim_end=date_dim_end,
                incremental=con,
                log=log,
            )
            report["comparison"] = comparison
            criterion(
                "incremental_matches_full_refresh",
                comparison["all_match"],
                "all comparable Gold tables match"
                if comparison["all_match"]
                else "one or more Gold tables differ",
            )
        else:
            criterion(
                "incremental_matches_full_refresh",
                True,
                "skipped (comparison disabled)",
            )

        report["counts"] = {
            "bronze_before_prune": bronze_before_prune,
            "bronze_after_prune": bronze_after,
            "silver_position_reports": _count(con, "silver_position_reports"),
            "silver_class_b_positions": _count(con, "silver_class_b_positions"),
            "silver_ship_static": _count(con, "silver_ship_static"),
            "silver_class_b_static": _count(con, "silver_class_b_static"),
            "fact_position_reports": final_positions,
            "fact_voyage_updates": _count(con, "fact_voyage_updates"),
            "fact_vessel_activity": _count(con, "fact_vessel_activity"),
            "fact_port_calls": port_calls,
            "fact_daily_vessel_activity": _count(
                con, "fact_daily_vessel_activity"
            ),
        }
    except Exception as exc:
        report["errors"].append(f"{type(exc).__name__}: {exc}")
        log.exception("Soak failed")
    finally:
        if con is not None:
            con.close()

    report["elapsed_seconds"] = round(time.perf_counter() - started, 3)
    failed = [item for item in report["criteria"] if not item["ok"]]
    report["status"] = "PASS" if not failed and not report["errors"] else "FAIL"
    return report


def _run_full_refresh_comparison(
    *,
    all_batches: Sequence[Batch],
    region_specs: Sequence[RegionSpec],
    with_maritime_areas: bool,
    loaded_at: datetime,
    date_dim_start: date,
    date_dim_end: date,
    incremental: duckdb.DuckDBPyConnection,
    log: logging.Logger,
) -> Dict[str, Any]:
    temp_dir = tempfile.mkdtemp(prefix="ais_soak_full_")
    full_path = os.path.join(temp_dir, "full_refresh.duckdb")
    con: Optional[duckdb.DuckDBPyConnection] = None
    try:
        _create_bronze(full_path)
        con = duckdb.connect(full_path)
        _create_reference(
            con,
            region_specs,
            with_maritime_areas=with_maritime_areas,
            loaded_at=loaded_at,
        )
        _insert_batches(con, all_batches)
        result = transform.run_transform(
            con,
            full_refresh=True,
            date_dim_start=date_dim_start,
            date_dim_end=date_dim_end,
            log=log,
        )
        comparison = compare_databases(incremental, con)
        comparison["transform_status"] = result.get("status")
        return comparison
    finally:
        if con is not None:
            con.close()
        shutil.rmtree(temp_dir, ignore_errors=True)


# --------------------------------------------------------------------------- #
# Reporting
# --------------------------------------------------------------------------- #


def _json_safe(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return value


def format_report(report: Dict[str, Any]) -> str:
    """Render a compact human-readable summary."""
    config = report.get("config", {})
    lines = [
        f"Soak: {report['status']}",
        f"  database: {report['database']}",
        (
            f"  fixture: {config.get('days')} day(s), "
            f"{len(config.get('regions', []))} region(s), "
            f"{config.get('vessels_per_region')} vessel(s)/region"
        ),
    ]
    cycles = report.get("cycles", [])
    if cycles:
        failed = sum(
            1 for c in cycles if c.get("status") not in ("ok", "no_bronze")
        )
        lines.append(
            f"  cycles: {len(cycles)} total, {failed} failed, "
            f"{sum(c.get('rows_inserted', 0) for c in cycles)} rows inserted"
        )
    counts = report.get("counts", {})
    if counts:
        lines.append(
            f"  facts: {counts.get('fact_position_reports')} positions, "
            f"{counts.get('fact_port_calls')} port calls, "
            f"{counts.get('fact_daily_vessel_activity')} vessel-days"
        )
    quality_summary = report.get("quality")
    if quality_summary:
        lines.append(
            f"  quality: {quality_summary.get('status')} "
            f"({quality_summary.get('failed')} failed, "
            f"{quality_summary.get('warned')} warned, "
            f"{quality_summary.get('skipped')} skipped)"
        )
    analytics_summary = report.get("analytics")
    if analytics_summary:
        lines.append(f"  analytics: {analytics_summary.get('status')}")
    prune = report.get("prune")
    if prune:
        lines.append(
            f"  prune: deleted {prune.get('deleted')} rows, "
            f"kept {prune.get('preserved_unprocessed')} unprocessed"
        )
    publish_report = report.get("publish")
    if publish_report:
        if publish_report.get("skipped"):
            lines.append("  publish: skipped")
        else:
            lines.append(
                f"  publish: {publish_report.get('mode')} -> "
                f"{publish_report.get('artifact')}"
            )
    comparison = report.get("comparison")
    if comparison:
        lines.append(
            f"  full refresh: {'match' if comparison.get('all_match') else 'DIFFERS'}"
        )
    lines.append(f"  elapsed: {report.get('elapsed_seconds')}s")
    lines.append("  criteria:")
    for item in report.get("criteria", []):
        mark = "PASS" if item["ok"] else "FAIL"
        lines.append(f"    [{mark}] {item['name']}: {item['detail']}")
    if report.get("errors"):
        lines.append("  errors:")
        for error in report["errors"]:
            lines.append(f"    {error}")
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Offline multi-day, multi-region soak harness for the AIS pipeline. "
            "The daemon and the AIS API key are never used."
        )
    )
    parser.add_argument(
        "--db",
        help=(
            "Database path. Defaults to a new file in a temporary directory. "
            "The live warehouse and serving artifacts are refused."
        ),
    )
    parser.add_argument("--days", type=int, default=3, help="fixture days (default: 3)")
    parser.add_argument(
        "--regions",
        help=(
            "Comma-separated region names (default: all). Choose from "
            + ", ".join(DEFAULT_REGIONS)
        ),
    )
    parser.add_argument(
        "--vessels-per-region",
        type=int,
        default=2,
        help="vessels per region (default: 2; odd-indexed vessels are Class B)",
    )
    parser.add_argument(
        "--cycles-per-day",
        type=int,
        default=3,
        help="transform cycles per fixture day (default: 3)",
    )
    parser.add_argument(
        "--seed", type=int, default=20260101, help="deterministic fixture seed"
    )
    parser.add_argument(
        "--outage-cycle",
        type=int,
        default=None,
        help="cycle index to simulate an outage on; -1 disables (default: auto)",
    )
    parser.add_argument(
        "--prune-days",
        type=float,
        default=1.0,
        help="retention window for the watermark-safe prune (default: 1.0)",
    )
    parser.add_argument(
        "--publish",
        choices=(
            publish.MODE_NONE,
            publish.MODE_DUCKDB,
            publish.MODE_PARQUET,
            publish.MODE_BOTH,
        ),
        default=publish.MODE_DUCKDB,
        help="serving artifact to publish (default: duckdb)",
    )
    parser.add_argument(
        "--no-areas",
        action="store_true",
        help="skip synthetic maritime areas",
    )
    parser.add_argument(
        "--no-compare",
        action="store_true",
        help="skip the incremental-vs-full-refresh comparison",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="replace an existing --db file (never a live artifact)",
    )
    parser.add_argument(
        "--keep",
        action="store_true",
        help="keep the temporary database and serving directory",
    )
    parser.add_argument(
        "--report",
        help="write the full JSON report to this path",
    )
    parser.add_argument(
        "--log-level",
        default="WARNING",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="console log level (default: WARNING)",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    settings.setup_logging(args.log_level.upper())
    logging.getLogger("ais.soak").setLevel(args.log_level.upper())

    regions = None
    if args.regions:
        regions = [part.strip() for part in args.regions.split(",") if part.strip()]
    try:
        resolved_regions = _resolve_regions(regions)
    except ValueError as exc:
        parser.error(str(exc))
        return EXIT_USAGE

    temp_dir: Optional[str] = None
    if args.db:
        try:
            db_path = assert_safe_path(args.db)
        except UnsafePathError as exc:
            print(str(exc), file=sys.stderr)
            return EXIT_UNSAFE
    else:
        temp_dir = tempfile.mkdtemp(prefix="ais_soak_")
        db_path = os.path.join(temp_dir, "soak.duckdb")

    try:
        report = run_soak(
            db_path,
            days=args.days,
            regions=[region.name for region in resolved_regions],
            vessels_per_region=args.vessels_per_region,
            cycles_per_day=args.cycles_per_day,
            seed=args.seed,
            outage_cycle=args.outage_cycle,
            prune_days=args.prune_days,
            publish_mode=args.publish,
            with_maritime_areas=not args.no_areas,
            compare_full_refresh=not args.no_compare,
            overwrite=args.overwrite,
            log=logging.getLogger("ais.soak"),
        )
    except UnsafePathError as exc:
        print(str(exc), file=sys.stderr)
        return EXIT_UNSAFE
    except (ValueError, FileExistsError) as exc:
        print(str(exc), file=sys.stderr)
        return EXIT_USAGE

    print(format_report(report))
    if args.report:
        report_path = os.path.abspath(args.report)
        parent = os.path.dirname(report_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(report_path, "w", encoding="utf-8") as handle:
            json.dump(_json_safe(report), handle, indent=2, sort_keys=True)
            handle.write("\n")
        print(f"\nJSON report: {report_path}")

    if temp_dir and not args.keep:
        shutil.rmtree(temp_dir, ignore_errors=True)
    elif temp_dir:
        print(f"\nKept database: {db_path}")

    return EXIT_OK if report["status"] == "PASS" else EXIT_FAILED


if __name__ == "__main__":
    raise SystemExit(main())
