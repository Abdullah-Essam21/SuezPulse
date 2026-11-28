#!/usr/bin/env python3
"""Silver/Gold transformation runner (Medallion: Bronze -> Silver -> Gold).

Executes the SQL scripts in ``sql/`` against the DuckDB warehouse to turn the
raw Bronze landing table into the analytical Star Schema documented in
``ais_pipeline_specification.md``.

* ``10_schema.sql`` - creates the Silver/Gold schema (idempotent).
* ``20_silver_load.sql`` - parses/validates new Bronze rows into Silver.
* ``25_port_dimension.sql`` - builds the Gold ``dim_port`` from ``silver_ports``.
* ``26_maritime_area_dimension.sql`` - builds ``dim_maritime_area``.
* ``30_gold_load.sql`` - builds ``dim_vessel`` and ``fact_position_reports``.
* ``31_position_movement.sql`` - derives the Phase 4 movement metrics for the
  facts of every affected MMSI (with a one-time backfill for legacy rows).
* ``32_position_maritime_area.sql`` - assigns the Phase 5 ``maritime_area_key``
  with a point-in-polygon match against ``silver_maritime_areas``.
* ``33_vessel_activity.sql`` - derives the Phase 6 ``fact_vessel_activity``
  segments from consecutive position observations.
* ``34_position_port.sql`` - assigns the Phase 7 ``port_key``,
  ``distance_to_port_nm`` and ``within_port_radius`` proximity observation.
* ``35_port_calls.sql`` - infers the Phase 7 ``fact_port_calls`` visits from a
  continuous run of in-radius observations.
* ``36_date_dimension.sql`` - generates the Phase 8 ``dim_date`` calendar.
* ``37_daily_vessel_activity.sql`` - aggregates the Phase 8
  ``fact_daily_vessel_activity`` per UTC date and vessel.

The load is incremental: a ``transform_state`` watermark records how far Bronze
has been consumed, and every Silver/Gold insert is guarded by an anti-join on a
natural key so re-runs are idempotent.

Run::

    python transform.py                  # incremental load
    python transform.py --publish        # incremental load + serving artifact
    python transform.py --full-refresh   # drop Silver/Gold and rebuild

NOTE ON CONCURRENCY
-------------------
DuckDB allows either ONE read-write process OR many read-only processes on a
database file - never both. Because this script writes, it needs exclusive
access, so it cannot run while ``ingest.py`` is holding the same file open.
See ``docs/IMPLEMENTATION_NOTES.md`` §7 for the orchestration options.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
from datetime import date, datetime, timedelta
from typing import Any, Dict, Optional, Sequence

import duckdb

import publish
import reference
import settings

try:  # Optional dependency; the CLI works without a .env file.
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    def load_dotenv(*_args: Any, **_kwargs: Any) -> bool:
        return False

LOG = logging.getLogger("ais.transform")

SQL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql")
PIPELINE_NAME = "silver_gold"
EPOCH = datetime(1970, 1, 1)

RESET_SQL = "00_reset.sql"
SCHEMA_SQL = "10_schema.sql"
PORT_DIM_SQL = "25_port_dimension.sql"
MARITIME_AREA_DIM_SQL = "26_maritime_area_dimension.sql"
LOAD_SQL = ("20_silver_load.sql", "30_gold_load.sql")
MOVEMENT_SQL = "31_position_movement.sql"
MOVEMENT_MARKER = "position_movement_v1"
MARITIME_AREA_SQL = "32_position_maritime_area.sql"
MARITIME_AREA_MARKER = "position_maritime_area_v1"
ACTIVITY_SQL = "33_vessel_activity.sql"
ACTIVITY_MARKER = "vessel_activity_v1"
PORT_OBSERVATION_SQL = "34_position_port.sql"
PORT_OBSERVATION_MARKER = "position_port_v1"
PORT_CALLS_SQL = "35_port_calls.sql"
PORT_CALLS_MARKER = "port_calls_v2"
PORT_CALL_METHOD = "RADIUS_DWELL"
CONFIDENCE_LEVELS = ("HIGH", "MEDIUM", "LOW")
DESTINATION_STATUSES = ("MATCHED", "UNMATCHED", "MISSING", "INVALID_FORMAT")
DATE_DIM_SQL = "36_date_dimension.sql"
DATE_DIM_MARKER = "dim_date_v1"
DAILY_ACTIVITY_SQL = "37_daily_vessel_activity.sql"
DAILY_ACTIVITY_MARKER = "daily_activity_v1"

COUNTED_TABLES = (
    "silver_position_reports",
    "silver_class_b_positions",
    "silver_ship_static",
    "silver_class_b_static",
    "silver_aids_to_navigation",
    "dim_vessel",
    "dim_port",
    "dim_maritime_area",
    "dim_date",
    "dim_aid_to_navigation",
    "fact_position_reports",
    "fact_voyage_updates",
    "fact_vessel_activity",
    "fact_port_calls",
    "fact_daily_vessel_activity",
)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def read_sql(name: str) -> str:
    """Read one of the packaged SQL scripts."""
    with open(os.path.join(SQL_DIR, name), "r", encoding="utf-8") as handle:
        return handle.read()


def table_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    row = con.execute(
        """
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = current_schema() AND table_name = ?
        """,
        [name],
    ).fetchone()
    return row is not None


def table_has_column(
    con: duckdb.DuckDBPyConnection, table: str, column: str
) -> bool:
    """Return True when ``table`` exists and has ``column``."""
    row = con.execute(
        """
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = ?
          AND column_name = ?
        """,
        [table, column],
    ).fetchone()
    return row is not None


def table_counts(con: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    """Row counts for the tables the transform maintains."""
    counts: Dict[str, int] = {}
    for name in COUNTED_TABLES:
        if table_exists(con, name):
            counts[name] = con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
    return counts


def validate_dim_port(con: duckdb.DuckDBPyConnection) -> Dict[str, Any]:
    """Run the Phase 2 quality checks against ``dim_port``.

    Uniqueness is also enforced by the table's primary/unique keys; this
    function makes the result visible in the transform log and gives tests a
    single place to assert on.  A missing name or duplicate coordinate pair is
    a warning, not a hard failure, because both occur in valid reference data.
    """
    if not table_exists(con, "dim_port"):
        return {
            "status": "MISSING",
            "rows": 0,
            "notes": "dim_port table does not exist",
        }

    row = con.execute(
        """
        SELECT
            count(*)                                                          AS rows,
            count(*) - count(DISTINCT port_key)                               AS duplicate_keys,
            count(*) - count(DISTINCT port_code)                              AS duplicate_codes,
            count(*) FILTER (
                WHERE port_code IS NULL
                   OR NOT regexp_matches(port_code, '^[A-Z]{2}[A-Z0-9]{3}$')
            )                                                                 AS invalid_codes,
            count(*) FILTER (
                WHERE latitude IS NULL OR longitude IS NULL
            )                                                                 AS missing_coords,
            count(*) FILTER (
                WHERE latitude NOT BETWEEN -90.0 AND 90.0
                   OR longitude NOT BETWEEN -180.0 AND 180.0
            )                                                                 AS invalid_coords,
            count(*) FILTER (
                WHERE port_name IS NULL OR trim(port_name) = ''
            )                                                                 AS missing_names,
            count(*) FILTER (
                WHERE country_code IS NOT NULL
                  AND NOT regexp_matches(country_code, '^[A-Z]{2}$')
            )                                                                 AS invalid_countries,
            count(*) FILTER (WHERE is_current IS DISTINCT FROM TRUE)          AS inactive_rows
        FROM dim_port
        """
    ).fetchone()

    duplicate_coords = con.execute(
        """
        SELECT count(*) FROM (
            SELECT latitude, longitude, count(*) AS n
            FROM dim_port
            GROUP BY 1, 2
            HAVING count(*) > 1
        )
        """
    ).fetchone()[0]

    source_counts = con.execute(
        """
        SELECT source, count(*) AS n
        FROM dim_port
        GROUP BY 1
        ORDER BY 2 DESC
        """
    ).fetchall()

    result = {
        "rows": int(row[0]),
        "duplicate_keys": int(row[1]),
        "duplicate_codes": int(row[2]),
        "invalid_codes": int(row[3]),
        "missing_coords": int(row[4]),
        "invalid_coords": int(row[5]),
        "missing_names": int(row[6]),
        "invalid_countries": int(row[7]),
        "inactive_rows": int(row[8]),
        "duplicate_coordinate_groups": int(duplicate_coords),
        "sources": {str(source): int(count) for source, count in source_counts},
    }

    hard_failures = (
        result["duplicate_keys"] > 0,
        result["duplicate_codes"] > 0,
        result["invalid_codes"] > 0,
        result["missing_coords"] > 0,
        result["invalid_coords"] > 0,
        result["inactive_rows"] > 0,
    )
    if any(hard_failures):
        result["status"] = "FAIL"
    elif (
        result["rows"] == 0
        or result["missing_names"] > 0
        or result["invalid_countries"] > 0
        or result["duplicate_coordinate_groups"] > 0
    ):
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']}; duplicate_keys={result['duplicate_keys']}; "
        f"duplicate_codes={result['duplicate_codes']}; "
        f"invalid_codes={result['invalid_codes']}; "
        f"missing_coords={result['missing_coords']}; "
        f"invalid_coords={result['invalid_coords']}; "
        f"missing_names={result['missing_names']}; "
        f"invalid_countries={result['invalid_countries']}; "
        f"inactive_rows={result['inactive_rows']}; "
        f"duplicate_coordinate_groups={result['duplicate_coordinate_groups']}; "
        f"sources={json.dumps(result['sources'], sort_keys=True)}"
    )
    return result


def validate_dim_maritime_area(con: duckdb.DuckDBPyConnection) -> Dict[str, Any]:
    """Run the Phase 3 quality checks against ``dim_maritime_area``.

    Uniqueness is also enforced by the table keys.  Spatial *coverage* is
    checked by comparing the dimension against ``silver_maritime_areas``: every
    source feature must be represented exactly once.  Geometry stays in Silver,
    so this function never needs the spatial extension.
    """
    if not table_exists(con, "dim_maritime_area"):
        return {
            "status": "MISSING",
            "rows": 0,
            "notes": "dim_maritime_area table does not exist",
        }

    row = con.execute(
        """
        SELECT
            count(*)                                                          AS rows,
            count(*) - count(DISTINCT maritime_area_key)                      AS duplicate_keys,
            count(*) - count(DISTINCT source_area_id)                         AS duplicate_ids,
            count(*) FILTER (
                WHERE source_area_id IS NULL OR trim(source_area_id) = ''
            )                                                                 AS missing_ids,
            count(*) FILTER (
                WHERE area_name IS NULL OR trim(area_name) = ''
            )                                                                 AS missing_names,
            count(*) FILTER (
                WHERE country_code IS NOT NULL
                  AND NOT regexp_matches(country_code, '^[A-Z]{3}$')
            )                                                                 AS invalid_countries,
            count(*) FILTER (
                WHERE centroid_lat IS NOT NULL
                  AND centroid_lat NOT BETWEEN -90.0 AND 90.0
            )                                                                 AS invalid_lat,
            count(*) FILTER (
                WHERE centroid_lon IS NOT NULL
                  AND centroid_lon NOT BETWEEN -180.0 AND 180.0
            )                                                                 AS invalid_lon,
            count(*) FILTER (
                WHERE area_km2 IS NOT NULL AND area_km2 < 0
            )                                                                 AS invalid_area,
            count(*) FILTER (WHERE is_current IS DISTINCT FROM TRUE)          AS inactive_rows
        FROM dim_maritime_area
        """
    ).fetchone()

    pol_types = con.execute(
        """
        SELECT pol_type, count(*) AS n
        FROM dim_maritime_area
        GROUP BY 1
        ORDER BY 2 DESC
        """
    ).fetchall()

    # Coverage against the source snapshot.  When the source is empty the
    # dimension is intentionally preserved, so coverage is not meaningful.
    source_rows = 0
    missing_from_dim = 0
    extra_in_dim = 0
    if table_exists(con, "silver_maritime_areas"):
        source_rows = int(
            con.execute("SELECT count(*) FROM silver_maritime_areas").fetchone()[0]
        )
        if source_rows > 0:
            coverage = con.execute(
                """
                WITH src AS (
                    SELECT trim(regexp_replace(source_area_id, '\\s+', ' ', 'g'))
                               AS source_area_id
                    FROM silver_maritime_areas
                    WHERE source_area_id IS NOT NULL
                      AND trim(source_area_id) <> ''
                )
                SELECT
                    (
                        SELECT count(*)
                        FROM src s
                        WHERE NOT EXISTS (
                            SELECT 1 FROM dim_maritime_area d
                            WHERE d.source_area_id = s.source_area_id
                        )
                    ) AS missing_from_dim,
                    (
                        SELECT count(*)
                        FROM dim_maritime_area d
                        WHERE NOT EXISTS (
                            SELECT 1 FROM src s
                            WHERE s.source_area_id = d.source_area_id
                        )
                    ) AS extra_in_dim
                """
            ).fetchone()
            missing_from_dim = int(coverage[0])
            extra_in_dim = int(coverage[1])

    result = {
        "rows": int(row[0]),
        "duplicate_keys": int(row[1]),
        "duplicate_ids": int(row[2]),
        "missing_ids": int(row[3]),
        "missing_names": int(row[4]),
        "invalid_countries": int(row[5]),
        "invalid_lat": int(row[6]),
        "invalid_lon": int(row[7]),
        "invalid_area": int(row[8]),
        "inactive_rows": int(row[9]),
        "source_rows": source_rows,
        "missing_from_dim": missing_from_dim,
        "extra_in_dim": extra_in_dim,
        "pol_types": {str(name): int(count) for name, count in pol_types},
    }

    hard_failures = (
        result["duplicate_keys"] > 0,
        result["duplicate_ids"] > 0,
        result["missing_ids"] > 0,
        result["invalid_lat"] > 0,
        result["invalid_lon"] > 0,
        result["invalid_area"] > 0,
        result["inactive_rows"] > 0,
        result["missing_from_dim"] > 0,
        result["extra_in_dim"] > 0,
    )
    if any(hard_failures):
        result["status"] = "FAIL"
    elif (
        result["rows"] == 0
        or result["missing_names"] > 0
        or result["invalid_countries"] > 0
    ):
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']}; source_rows={result['source_rows']}; "
        f"duplicate_keys={result['duplicate_keys']}; "
        f"duplicate_ids={result['duplicate_ids']}; "
        f"missing_ids={result['missing_ids']}; "
        f"missing_names={result['missing_names']}; "
        f"invalid_countries={result['invalid_countries']}; "
        f"invalid_lat={result['invalid_lat']}; "
        f"invalid_lon={result['invalid_lon']}; "
        f"invalid_area={result['invalid_area']}; "
        f"inactive_rows={result['inactive_rows']}; "
        f"missing_from_dim={result['missing_from_dim']}; "
        f"extra_in_dim={result['extra_in_dim']}; "
        f"pol_types={json.dumps(result['pol_types'], sort_keys=True)}"
    )
    return result


def validate_position_movement(
    con: duckdb.DuckDBPyConnection,
    gap_threshold_minutes: float = settings.DEFAULT_AIS_GAP_THRESHOLD_MINUTES,
    max_plausible_speed_knots: float = settings.DEFAULT_AIS_MAX_PLAUSIBLE_SPEED_KNOTS,
) -> Dict[str, Any]:
    """Run the Phase 4 quality checks against ``fact_position_reports``.

    The derived movement columns must be internally consistent with the
    original AIS measurements.  ``is_invalid_movement`` is an analytical flag,
    not a defect: impossible jumps are expected in real AIS data and are
    reported as a count rather than a failure.  Only structural mistakes (for
    example a previous timestamp without an elapsed time, or a flag that does
    not match its formula) fail the check.
    """
    if not table_exists(con, "fact_position_reports"):
        return {
            "status": "MISSING",
            "rows": 0,
            "notes": "fact_position_reports table does not exist",
        }

    row = con.execute(
        """
        SELECT
            count(*)                                                          AS rows,
            count(*) FILTER (
                WHERE previous_timestamp_utc IS NULL
            )                                                                 AS first_observations,
            count(*) FILTER (
                WHERE previous_timestamp_utc IS NOT NULL
            )                                                                 AS movement_rows,
            count(*) FILTER (WHERE is_signal_gap)                             AS signal_gaps,
            count(*) FILTER (WHERE is_invalid_movement)                       AS invalid_movements,
            count(*) FILTER (
                WHERE elapsed_seconds < 0
            )                                                                 AS negative_elapsed,
            count(*) FILTER (
                WHERE elapsed_seconds IS NOT NULL
                  AND previous_timestamp_utc IS NULL
            )                                                                 AS elapsed_without_previous,
            count(*) FILTER (
                WHERE previous_timestamp_utc IS NOT NULL
                  AND elapsed_seconds IS NULL
            )                                                                 AS previous_without_elapsed,
            count(*) FILTER (
                WHERE previous_timestamp_utc IS NOT NULL
                  AND distance_from_previous_nm IS NULL
            )                                                                 AS distance_missing,
            count(*) FILTER (
                WHERE elapsed_seconds > 0
                  AND distance_from_previous_nm IS NOT NULL
                  AND calculated_speed_knots IS NULL
            )                                                                 AS calculated_speed_missing,
            count(*) FILTER (
                WHERE course_change_degrees IS NOT NULL
                  AND (course_change_degrees < -180.0
                       OR course_change_degrees >= 180.0)
            )                                                                 AS course_change_out_of_range,
            count(*) FILTER (
                WHERE elapsed_seconds IS NOT NULL
                  AND is_signal_gap IS DISTINCT FROM
                      (elapsed_seconds > ?)
            )                                                                 AS signal_gap_inconsistent,
            count(*) FILTER (
                WHERE is_invalid_movement IS DISTINCT FROM (
                    CASE
                        WHEN previous_timestamp_utc IS NULL THEN FALSE
                        WHEN elapsed_seconds < 0 THEN TRUE
                        WHEN elapsed_seconds = 0
                         AND COALESCE(distance_from_previous_nm, 0.0) > 0 THEN TRUE
                        WHEN calculated_speed_knots IS NOT NULL
                         AND calculated_speed_knots > ? THEN TRUE
                        ELSE FALSE
                    END
                )
            )                                                                 AS invalid_movement_inconsistent,
            count(*) FILTER (
                WHERE previous_timestamp_utc IS NULL
                  AND (elapsed_seconds IS NOT NULL
                       OR distance_from_previous_nm IS NOT NULL
                       OR calculated_speed_knots IS NOT NULL
                       OR speed_difference_knots IS NOT NULL
                       OR course_change_degrees IS NOT NULL
                       OR is_signal_gap IS DISTINCT FROM FALSE
                       OR is_invalid_movement IS DISTINCT FROM FALSE)
            )                                                                 AS first_observation_inconsistent,
            count(*) FILTER (
                WHERE speed_difference_knots IS DISTINCT FROM (
                    CASE
                        WHEN calculated_speed_knots IS NOT NULL
                         AND speed_over_ground IS NOT NULL
                            THEN calculated_speed_knots - speed_over_ground
                        ELSE NULL
                    END
                )
            )                                                                 AS speed_difference_inconsistent
        FROM fact_position_reports
        """,
        [gap_threshold_minutes * 60.0, max_plausible_speed_knots],
    ).fetchone()

    result = {
        "rows": int(row[0]),
        "first_observations": int(row[1]),
        "movement_rows": int(row[2]),
        "signal_gaps": int(row[3]),
        "invalid_movements": int(row[4]),
        "negative_elapsed": int(row[5]),
        "elapsed_without_previous": int(row[6]),
        "previous_without_elapsed": int(row[7]),
        "distance_missing": int(row[8]),
        "calculated_speed_missing": int(row[9]),
        "course_change_out_of_range": int(row[10]),
        "signal_gap_inconsistent": int(row[11]),
        "invalid_movement_inconsistent": int(row[12]),
        "first_observation_inconsistent": int(row[13]),
        "speed_difference_inconsistent": int(row[14]),
    }

    hard_failures = (
        result["negative_elapsed"] > 0,
        result["elapsed_without_previous"] > 0,
        result["previous_without_elapsed"] > 0,
        result["distance_missing"] > 0,
        result["calculated_speed_missing"] > 0,
        result["course_change_out_of_range"] > 0,
        result["signal_gap_inconsistent"] > 0,
        result["invalid_movement_inconsistent"] > 0,
        result["first_observation_inconsistent"] > 0,
        result["speed_difference_inconsistent"] > 0,
    )
    if any(hard_failures):
        result["status"] = "FAIL"
    elif result["rows"] == 0:
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']}; "
        f"first_observations={result['first_observations']}; "
        f"movement_rows={result['movement_rows']}; "
        f"signal_gaps={result['signal_gaps']}; "
        f"invalid_movements={result['invalid_movements']}; "
        f"negative_elapsed={result['negative_elapsed']}; "
        f"elapsed_without_previous={result['elapsed_without_previous']}; "
        f"previous_without_elapsed={result['previous_without_elapsed']}; "
        f"distance_missing={result['distance_missing']}; "
        f"calculated_speed_missing={result['calculated_speed_missing']}; "
        f"course_change_out_of_range={result['course_change_out_of_range']}; "
        f"signal_gap_inconsistent={result['signal_gap_inconsistent']}; "
        f"invalid_movement_inconsistent={result['invalid_movement_inconsistent']}; "
        f"first_observation_inconsistent={result['first_observation_inconsistent']}; "
        f"speed_difference_inconsistent={result['speed_difference_inconsistent']}"
    )
    return result


def validate_position_maritime_area(
    con: duckdb.DuckDBPyConnection,
) -> Dict[str, Any]:
    """Run the Phase 5 quality checks against ``fact_position_reports``.

    ``maritime_area_key IS NULL`` is valid: it means the observation could not
    be matched, either because its coordinates are invalid or because the point
    falls outside every reference polygon.  The hard failures are structural:
    a key that does not exist in ``dim_maritime_area`` (a broken logical
    reference), or a key on a fact whose coordinates are invalid (the spatial
    step should have left it NULL).
    """
    if not table_exists(con, "fact_position_reports"):
        return {
            "status": "MISSING",
            "rows": 0,
            "notes": "fact_position_reports table does not exist",
        }

    has_dimension = table_exists(con, "dim_maritime_area")
    reference_rows = 0
    if has_dimension:
        reference_rows = int(
            con.execute("SELECT count(*) FROM dim_maritime_area").fetchone()[0]
        )

    if has_dimension:
        row = con.execute(
            """
            WITH facts AS (
                SELECT
                    f.maritime_area_key,
                    f.latitude,
                    f.longitude,
                    d.maritime_area_key AS dim_key
                FROM fact_position_reports f
                LEFT JOIN dim_maritime_area d
                  ON d.maritime_area_key = f.maritime_area_key
            )
            SELECT
                count(*) AS rows,
                count(*) FILTER (
                    WHERE maritime_area_key IS NOT NULL
                ) AS matched_rows,
                count(*) FILTER (
                    WHERE maritime_area_key IS NULL
                ) AS unmatched_rows,
                count(*) FILTER (
                    WHERE latitude IS NULL OR longitude IS NULL
                       OR latitude NOT BETWEEN -90.0 AND 90.0
                       OR longitude NOT BETWEEN -180.0 AND 180.0
                ) AS invalid_coordinates,
                count(*) FILTER (
                    WHERE maritime_area_key IS NOT NULL
                      AND (latitude IS NULL OR longitude IS NULL
                           OR latitude NOT BETWEEN -90.0 AND 90.0
                           OR longitude NOT BETWEEN -180.0 AND 180.0)
                ) AS invalid_coordinates_with_key,
                count(*) FILTER (
                    WHERE maritime_area_key IS NOT NULL
                      AND dim_key IS NULL
                ) AS orphan_keys
            FROM facts
            """
        ).fetchone()
    else:
        row = con.execute(
            """
            SELECT
                count(*) AS rows,
                count(*) FILTER (
                    WHERE maritime_area_key IS NOT NULL
                ) AS matched_rows,
                count(*) FILTER (
                    WHERE maritime_area_key IS NULL
                ) AS unmatched_rows,
                count(*) FILTER (
                    WHERE latitude IS NULL OR longitude IS NULL
                       OR latitude NOT BETWEEN -90.0 AND 90.0
                       OR longitude NOT BETWEEN -180.0 AND 180.0
                ) AS invalid_coordinates,
                count(*) FILTER (
                    WHERE maritime_area_key IS NOT NULL
                      AND (latitude IS NULL OR longitude IS NULL
                           OR latitude NOT BETWEEN -90.0 AND 90.0
                           OR longitude NOT BETWEEN -180.0 AND 180.0)
                ) AS invalid_coordinates_with_key,
                count(*) FILTER (
                    WHERE maritime_area_key IS NOT NULL
                ) AS orphan_keys
            FROM fact_position_reports
            """
        ).fetchone()

    result = {
        "rows": int(row[0]),
        "matched_rows": int(row[1]),
        "unmatched_rows": int(row[2]),
        "invalid_coordinates": int(row[3]),
        "invalid_coordinates_with_key": int(row[4]),
        "orphan_keys": int(row[5]),
        "reference_rows": reference_rows,
    }

    hard_failures = (
        result["orphan_keys"] > 0,
        result["invalid_coordinates_with_key"] > 0,
    )
    if any(hard_failures):
        result["status"] = "FAIL"
    elif result["rows"] == 0:
        result["status"] = "WARN"
    elif reference_rows == 0:
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']}; "
        f"matched_rows={result['matched_rows']}; "
        f"unmatched_rows={result['unmatched_rows']}; "
        f"invalid_coordinates={result['invalid_coordinates']}; "
        f"invalid_coordinates_with_key={result['invalid_coordinates_with_key']}; "
        f"orphan_keys={result['orphan_keys']}; "
        f"reference_rows={result['reference_rows']}"
    )
    return result


ACTIVITY_STATES = (
    "STATIONARY",
    "SLOW_MOVEMENT",
    "MOVING",
    "HIGH_SPEED",
    "SIGNAL_GAP",
    "UNKNOWN",
)


def validate_vessel_activity(
    con: duckdb.DuckDBPyConnection,
) -> Dict[str, Any]:
    """Run the Phase 6 quality checks against ``fact_vessel_activity``.

    The segment table is derived, so the checks focus on structural integrity:
    every fact belongs to exactly one segment (``covered_positions`` equals the
    position-fact count), segments do not overlap, and each metric agrees with
    the timestamps and counts it summarises.  A ``SIGNAL_GAP`` segment must
    carry at least one gap observation, and no other state may carry one.

    ``activity_id`` is a surrogate assigned on every rebuild, so duplicates or
    NULLs are hard failures.  A missing ``dim_vessel`` row is also a hard
    failure (the FK should already prevent it).

    An out-of-range coordinate inherited from an upstream fact is reported as a
    WARN, not a FAIL: Phase 5 already owns that data-quality signal, and the
    segment itself is still structurally sound.  Only an internally
    inconsistent pair (one coordinate present, the other missing) is a hard
    failure here.
    """
    if not table_exists(con, "fact_vessel_activity"):
        return {
            "status": "MISSING",
            "rows": 0,
            "notes": "fact_vessel_activity table does not exist",
        }

    source_rows = 0
    if table_exists(con, "fact_position_reports"):
        source_rows = int(
            con.execute("SELECT count(*) FROM fact_position_reports").fetchone()[0]
        )

    states = ", ".join(f"'{state}'" for state in ACTIVITY_STATES)
    row = con.execute(
        f"""
        WITH ordered AS (
            SELECT
                a.*,
                LAG(a.activity_end_timestamp) OVER (
                    PARTITION BY a.mmsi
                    ORDER BY a.activity_start_timestamp, a.activity_id
                ) AS previous_end
            FROM fact_vessel_activity a
        )
        SELECT
            count(*) AS rows,
            count(DISTINCT mmsi) AS vessels,
            COALESCE(SUM(position_count), 0) AS covered_positions,
            count(*) FILTER (
                WHERE activity_state IS NULL OR activity_state NOT IN ({states})
            ) AS invalid_state,
            count(*) FILTER (
                WHERE activity_start_timestamp IS NULL
                   OR activity_end_timestamp IS NULL
            ) AS missing_timestamps,
            count(*) FILTER (
                WHERE activity_end_timestamp < activity_start_timestamp
            ) AS end_before_start,
            count(*) FILTER (
                WHERE duration_minutes IS NULL OR duration_minutes < 0
            ) AS negative_duration,
            count(*) FILTER (
                WHERE position_count IS NULL OR position_count < 1
            ) AS invalid_position_count,
            count(*) FILTER (
                WHERE signal_gap_count IS NULL
                   OR signal_gap_count < 0
                   OR signal_gap_count > position_count
            ) AS invalid_signal_gap_count,
            count(*) FILTER (
                WHERE distance_nm IS NULL OR distance_nm < 0
            ) AS negative_distance,
            count(*) FILTER (
                WHERE average_speed_knots < 0
            ) AS negative_average_speed,
            count(*) FILTER (
                WHERE max_speed_knots < 0
            ) AS negative_max_speed,
            count(*) FILTER (
                WHERE (start_latitude IS NULL) <> (start_longitude IS NULL)
            ) AS inconsistent_start_coordinates,
            count(*) FILTER (
                WHERE start_latitude IS NOT NULL
                  AND start_longitude IS NOT NULL
                  AND (start_latitude NOT BETWEEN -90.0 AND 90.0
                       OR start_longitude NOT BETWEEN -180.0 AND 180.0)
            ) AS out_of_range_start_coordinates,
            count(*) FILTER (
                WHERE (end_latitude IS NULL) <> (end_longitude IS NULL)
            ) AS inconsistent_end_coordinates,
            count(*) FILTER (
                WHERE end_latitude IS NOT NULL
                  AND end_longitude IS NOT NULL
                  AND (end_latitude NOT BETWEEN -90.0 AND 90.0
                       OR end_longitude NOT BETWEEN -180.0 AND 180.0)
            ) AS out_of_range_end_coordinates,
            count(*) FILTER (
                WHERE previous_end IS NOT NULL
                  AND activity_start_timestamp < previous_end
            ) AS overlapping_segments,
            count(*) FILTER (
                WHERE activity_state = 'SIGNAL_GAP' AND signal_gap_count = 0
            ) AS signal_gap_state_without_gap,
            count(*) FILTER (
                WHERE activity_state <> 'SIGNAL_GAP' AND signal_gap_count > 0
            ) AS gap_count_without_state,
            count(*) FILTER (
                WHERE abs(
                    duration_minutes
                    - date_diff(
                        'millisecond',
                        activity_start_timestamp,
                        activity_end_timestamp
                    ) / 60000.0
                ) > 1e-6
            ) AS duration_inconsistent,
            count(*) FILTER (
                WHERE (
                    duration_minutes = 0
                    AND average_speed_knots IS NOT NULL
                )
                OR (
                    duration_minutes > 0
                    AND (
                        average_speed_knots IS NULL
                        OR abs(
                            average_speed_knots
                            - distance_nm / (duration_minutes / 60.0)
                        ) > 1e-6
                    )
                )
            ) AS average_speed_inconsistent,
            count(*) FILTER (WHERE activity_id IS NULL) AS missing_ids,
            count(*) - count(DISTINCT activity_id) AS duplicate_ids,
            count(*) FILTER (
                WHERE activity_state = 'SIGNAL_GAP'
            ) AS signal_gap_segments,
            count(*) FILTER (
                WHERE activity_state = 'UNKNOWN'
            ) AS unknown_segments
        FROM ordered
        """
    ).fetchone()

    orphan_mmsi = 0
    if table_exists(con, "dim_vessel"):
        orphan_mmsi = int(
            con.execute(
                """
                SELECT count(*)
                FROM fact_vessel_activity a
                LEFT JOIN dim_vessel d ON d.mmsi = a.mmsi
                WHERE d.mmsi IS NULL
                """
            ).fetchone()[0]
        )

    result = {
        "rows": int(row[0]),
        "vessels": int(row[1]),
        "covered_positions": int(row[2]),
        "source_rows": source_rows,
        "invalid_state": int(row[3]),
        "missing_timestamps": int(row[4]),
        "end_before_start": int(row[5]),
        "negative_duration": int(row[6]),
        "invalid_position_count": int(row[7]),
        "invalid_signal_gap_count": int(row[8]),
        "negative_distance": int(row[9]),
        "negative_average_speed": int(row[10]),
        "negative_max_speed": int(row[11]),
        "inconsistent_start_coordinates": int(row[12]),
        "out_of_range_start_coordinates": int(row[13]),
        "inconsistent_end_coordinates": int(row[14]),
        "out_of_range_end_coordinates": int(row[15]),
        "overlapping_segments": int(row[16]),
        "signal_gap_state_without_gap": int(row[17]),
        "gap_count_without_state": int(row[18]),
        "duration_inconsistent": int(row[19]),
        "average_speed_inconsistent": int(row[20]),
        "missing_ids": int(row[21]),
        "duplicate_ids": int(row[22]),
        "signal_gap_segments": int(row[23]),
        "unknown_segments": int(row[24]),
        "orphan_mmsi": orphan_mmsi,
    }

    hard_failures = (
        result["invalid_state"] > 0,
        result["missing_timestamps"] > 0,
        result["end_before_start"] > 0,
        result["negative_duration"] > 0,
        result["invalid_position_count"] > 0,
        result["invalid_signal_gap_count"] > 0,
        result["negative_distance"] > 0,
        result["negative_average_speed"] > 0,
        result["negative_max_speed"] > 0,
        result["inconsistent_start_coordinates"] > 0,
        result["inconsistent_end_coordinates"] > 0,
        result["overlapping_segments"] > 0,
        result["signal_gap_state_without_gap"] > 0,
        result["gap_count_without_state"] > 0,
        result["duration_inconsistent"] > 0,
        result["average_speed_inconsistent"] > 0,
        result["missing_ids"] > 0,
        result["duplicate_ids"] > 0,
        result["orphan_mmsi"] > 0,
        result["covered_positions"] != result["source_rows"],
    )
    coordinate_warnings = (
        result["out_of_range_start_coordinates"] > 0
        or result["out_of_range_end_coordinates"] > 0
    )
    if any(hard_failures):
        result["status"] = "FAIL"
    elif result["rows"] == 0 or coordinate_warnings:
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']}; "
        f"vessels={result['vessels']}; "
        f"covered_positions={result['covered_positions']}; "
        f"source_rows={result['source_rows']}; "
        f"signal_gap_segments={result['signal_gap_segments']}; "
        f"unknown_segments={result['unknown_segments']}; "
        f"invalid_state={result['invalid_state']}; "
        f"missing_timestamps={result['missing_timestamps']}; "
        f"end_before_start={result['end_before_start']}; "
        f"negative_duration={result['negative_duration']}; "
        f"invalid_position_count={result['invalid_position_count']}; "
        f"invalid_signal_gap_count={result['invalid_signal_gap_count']}; "
        f"negative_distance={result['negative_distance']}; "
        f"negative_average_speed={result['negative_average_speed']}; "
        f"negative_max_speed={result['negative_max_speed']}; "
        f"inconsistent_start_coordinates="
        f"{result['inconsistent_start_coordinates']}; "
        f"out_of_range_start_coordinates="
        f"{result['out_of_range_start_coordinates']}; "
        f"inconsistent_end_coordinates="
        f"{result['inconsistent_end_coordinates']}; "
        f"out_of_range_end_coordinates="
        f"{result['out_of_range_end_coordinates']}; "
        f"overlapping_segments={result['overlapping_segments']}; "
        f"signal_gap_state_without_gap={result['signal_gap_state_without_gap']}; "
        f"gap_count_without_state={result['gap_count_without_state']}; "
        f"duration_inconsistent={result['duration_inconsistent']}; "
        f"average_speed_inconsistent={result['average_speed_inconsistent']}; "
        f"missing_ids={result['missing_ids']}; "
        f"duplicate_ids={result['duplicate_ids']}; "
        f"orphan_mmsi={result['orphan_mmsi']}"
    )
    return result


def validate_position_port(
    con: duckdb.DuckDBPyConnection, port_radius_nm: float
) -> Dict[str, Any]:
    """Run the Phase 7 proximity checks against ``fact_position_reports``.

    The lower-level observation is the contract between the spatial step and
    the port-call step, so it is validated independently:

    * ``within_port_radius = TRUE`` must carry a port and a distance that is
      inside the configured radius;
    * ``within_port_radius = FALSE`` must carry neither;
    * ``within_port_radius`` itself must never be NULL.

    An invalid coordinate inherited from upstream is a WARN (Phase 5 owns that
    signal), but an invalid coordinate that nevertheless received a port match
    is a FAIL.
    """
    if not table_exists(con, "fact_position_reports"):
        return {
            "status": "MISSING",
            "rows": 0,
            "notes": "fact_position_reports table does not exist",
        }
    for column in ("port_key", "distance_to_port_nm", "within_port_radius"):
        if not table_has_column(con, "fact_position_reports", column):
            return {
                "status": "MISSING",
                "rows": 0,
                "notes": f"fact_position_reports.{column} does not exist",
            }

    reference_rows = 0
    if table_exists(con, "dim_port"):
        reference_rows = int(
            con.execute("SELECT count(*) FROM dim_port").fetchone()[0]
        )

    cursor = con.execute(
        """
        SELECT
            count(*) AS rows,
            count(*) FILTER (
                WHERE latitude IS NOT NULL
                  AND longitude IS NOT NULL
                  AND latitude  BETWEEN -90.0  AND 90.0
                  AND longitude BETWEEN -180.0 AND 180.0
            ) AS valid_coordinates,
            count(*) FILTER (
                WHERE latitude IS NULL
                   OR longitude IS NULL
                   OR latitude  NOT BETWEEN -90.0  AND 90.0
                   OR longitude NOT BETWEEN -180.0 AND 180.0
            ) AS invalid_coordinates,
            count(*) FILTER (WHERE within_port_radius IS TRUE)  AS matched_rows,
            count(*) FILTER (WHERE within_port_radius IS FALSE) AS unmatched_rows,
            count(*) FILTER (WHERE within_port_radius IS NULL)  AS null_within,
            count(*) FILTER (
                WHERE within_port_radius IS TRUE AND port_key IS NULL
            ) AS match_without_port,
            count(*) FILTER (
                WHERE within_port_radius IS TRUE
                  AND distance_to_port_nm IS NULL
            ) AS match_without_distance,
            count(*) FILTER (
                WHERE within_port_radius IS FALSE AND port_key IS NOT NULL
            ) AS port_without_match,
            count(*) FILTER (
                WHERE within_port_radius IS FALSE
                  AND distance_to_port_nm IS NOT NULL
            ) AS distance_without_match,
            count(*) FILTER (
                WHERE distance_to_port_nm < 0
            ) AS negative_distance,
            count(*) FILTER (
                WHERE distance_to_port_nm > ?
            ) AS distance_beyond_radius,
            count(*) FILTER (
                WHERE within_port_radius IS TRUE
                  AND (
                        latitude IS NULL
                     OR longitude IS NULL
                     OR latitude  NOT BETWEEN -90.0  AND 90.0
                     OR longitude NOT BETWEEN -180.0 AND 180.0
                  )
            ) AS invalid_coordinates_with_match
        FROM fact_position_reports
        """,
        [port_radius_nm],
    )
    columns = [description[0] for description in cursor.description]
    result = {
        key: int(value)
        for key, value in zip(columns, cursor.fetchone())
    }
    result["reference_rows"] = reference_rows

    orphan_port_keys = 0
    if table_exists(con, "dim_port"):
        orphan_port_keys = int(
            con.execute(
                """
                SELECT count(*)
                FROM fact_position_reports f
                LEFT JOIN dim_port d ON d.port_key = f.port_key
                WHERE f.port_key IS NOT NULL AND d.port_key IS NULL
                """
            ).fetchone()[0]
        )
    result["orphan_port_keys"] = orphan_port_keys

    hard_failures = (
        result["null_within"] > 0,
        result["match_without_port"] > 0,
        result["match_without_distance"] > 0,
        result["port_without_match"] > 0,
        result["distance_without_match"] > 0,
        result["negative_distance"] > 0,
        result["distance_beyond_radius"] > 0,
        result["invalid_coordinates_with_match"] > 0,
        result["orphan_port_keys"] > 0,
    )
    if any(hard_failures):
        result["status"] = "FAIL"
    elif (
        result["rows"] == 0
        or result["invalid_coordinates"] > 0
        or (result["rows"] > 0 and reference_rows == 0)
    ):
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']}; "
        f"valid_coordinates={result['valid_coordinates']}; "
        f"invalid_coordinates={result['invalid_coordinates']}; "
        f"matched_rows={result['matched_rows']}; "
        f"unmatched_rows={result['unmatched_rows']}; "
        f"reference_rows={result['reference_rows']}; "
        f"null_within={result['null_within']}; "
        f"match_without_port={result['match_without_port']}; "
        f"match_without_distance={result['match_without_distance']}; "
        f"port_without_match={result['port_without_match']}; "
        f"distance_without_match={result['distance_without_match']}; "
        f"negative_distance={result['negative_distance']}; "
        f"distance_beyond_radius={result['distance_beyond_radius']}; "
        f"invalid_coordinates_with_match="
        f"{result['invalid_coordinates_with_match']}; "
        f"orphan_port_keys={result['orphan_port_keys']}"
    )
    return result


def validate_port_calls(
    con: duckdb.DuckDBPyConnection, port_radius_nm: float
) -> Dict[str, Any]:
    """Run the Phase 7 quality checks against ``fact_port_calls``.

    The table is derived, so the checks focus on the invariants of an inferred
    visit: timestamps ordered, duration consistent with them, at least one
    position, a minimum distance inside the configured radius, valid
    confidence/method/destination labels, no overlap for one vessel, and no
    orphan vessel or port references.

    A single-position call and an implausibly long dwell are WARNs: they are
    weak or surprising evidence, not a broken row.  An empty table is a WARN
    (there may simply be no port traffic yet).
    """
    if not table_exists(con, "fact_port_calls"):
        return {
            "status": "MISSING",
            "rows": 0,
            "notes": "fact_port_calls table does not exist",
        }

    inside_fact_count = 0
    if table_exists(con, "fact_position_reports") and table_has_column(
        con, "fact_position_reports", "within_port_radius"
    ):
        inside_fact_count = int(
            con.execute(
                "SELECT count(*) FROM fact_position_reports "
                "WHERE within_port_radius IS TRUE"
            ).fetchone()[0]
        )

    cursor = con.execute(
        """
        WITH ordered AS (
            SELECT
                c.*,
                LAG(c.departure_timestamp) OVER (
                    PARTITION BY c.mmsi
                    ORDER BY c.arrival_timestamp, c.port_call_key
                ) AS previous_departure,
                LEAD(c.arrival_timestamp) OVER (
                    PARTITION BY c.mmsi
                    ORDER BY c.arrival_timestamp, c.port_call_key
                ) AS next_arrival
            FROM fact_port_calls c
        )
        SELECT
            count(*) AS rows,
            count(DISTINCT mmsi) AS vessels,
            count(DISTINCT port_key) AS ports,
            count(*) FILTER (WHERE is_open IS TRUE)  AS open_calls,
            count(*) FILTER (WHERE is_open IS FALSE) AS closed_calls,
            count(*) FILTER (
                WHERE confidence_level = 'HIGH'
            ) AS high_confidence,
            count(*) FILTER (
                WHERE confidence_level = 'MEDIUM'
            ) AS medium_confidence,
            count(*) FILTER (
                WHERE confidence_level = 'LOW'
            ) AS low_confidence,
            count(*) FILTER (WHERE port_call_key IS NULL) AS missing_ids,
            count(*) - count(DISTINCT port_call_key) AS duplicate_ids,
            count(*) FILTER (
                WHERE mmsi IS NULL OR port_key IS NULL
            ) AS missing_keys,
            count(*) FILTER (
                WHERE arrival_timestamp IS NULL
            ) AS missing_arrival,
            count(*) FILTER (
                WHERE departure_timestamp IS NULL
            ) AS missing_departure,
            count(*) FILTER (
                WHERE departure_timestamp < arrival_timestamp
            ) AS departure_before_arrival,
            count(*) FILTER (
                WHERE duration_minutes IS NULL OR duration_minutes < 0
            ) AS negative_duration,
            count(*) FILTER (
                WHERE abs(
                    duration_minutes
                    - date_diff(
                        'millisecond',
                        arrival_timestamp,
                        departure_timestamp
                    ) / 60000.0
                ) > 1e-6
            ) AS duration_inconsistent,
            count(*) FILTER (
                WHERE positions_inside_port IS NULL
                   OR positions_inside_port < 1
            ) AS invalid_position_count,
            count(*) FILTER (
                WHERE positions_inside_port = 1
            ) AS single_position_calls,
            count(*) FILTER (
                WHERE minimum_distance_to_port_nm IS NULL
                   OR minimum_distance_to_port_nm < 0
            ) AS invalid_min_distance,
            count(*) FILTER (
                WHERE minimum_distance_to_port_nm > ?
            ) AS min_distance_beyond_radius,
            count(*) FILTER (
                WHERE average_speed_knots < 0
                   OR maximum_speed_knots < 0
            ) AS negative_speed,
            count(*) FILTER (
                WHERE average_speed_knots IS NOT NULL
                  AND maximum_speed_knots IS NOT NULL
                  AND average_speed_knots > maximum_speed_knots + 1e-6
            ) AS speed_order_inconsistent,
            count(*) FILTER (
                WHERE confidence_level IS NULL
                   OR confidence_level NOT IN ('HIGH', 'MEDIUM', 'LOW')
            ) AS invalid_confidence,
            count(*) FILTER (
                WHERE detection_method IS NULL
                   OR detection_method <> 'RADIUS_DWELL'
            ) AS invalid_method,
            count(*) FILTER (
                WHERE is_open IS NULL
            ) AS missing_is_open,
            count(*) FILTER (
                WHERE previous_departure IS NOT NULL
                  AND arrival_timestamp < previous_departure
            ) AS overlapping_calls,
            count(*) FILTER (
                WHERE is_open IS TRUE AND next_arrival IS NOT NULL
            ) AS open_with_later_call,
            count(*) FILTER (
                WHERE duration_minutes > 259200
            ) AS unrealistic_dwell,
            count(*) FILTER (
                WHERE arrival_latitude IS NULL
                   OR arrival_longitude IS NULL
            ) AS missing_arrival_coordinates,
            count(*) FILTER (
                WHERE (departure_latitude IS NULL)
                   <> (departure_longitude IS NULL)
            ) AS inconsistent_departure_coordinates,
            count(*) FILTER (
                WHERE arrival_latitude IS NOT NULL
                  AND (
                        arrival_latitude  NOT BETWEEN -90.0  AND 90.0
                     OR arrival_longitude NOT BETWEEN -180.0 AND 180.0
                  )
            ) AS out_of_range_arrival,
            count(*) FILTER (
                WHERE departure_latitude IS NOT NULL
                  AND (
                        departure_latitude  NOT BETWEEN -90.0  AND 90.0
                     OR departure_longitude NOT BETWEEN -180.0 AND 180.0
                  )
            ) AS out_of_range_departure,
            count(*) FILTER (
                WHERE destination_match_status IS NULL
                   OR destination_match_status NOT IN (
                       'MATCHED', 'UNMATCHED', 'MISSING', 'INVALID_FORMAT'
                   )
            ) AS invalid_destination_status,
            count(*) FILTER (
                WHERE destination_match_status = 'MATCHED'
            ) AS destination_matched,
            count(*) FILTER (
                WHERE destination_match_status = 'UNMATCHED'
            ) AS destination_unmatched,
            count(*) FILTER (
                WHERE destination_match_status = 'MISSING'
            ) AS destination_missing,
            count(*) FILTER (
                WHERE destination_match_status = 'INVALID_FORMAT'
            ) AS destination_invalid,
            count(*) FILTER (
                WHERE created_at IS NULL
            ) AS missing_created_at,
            COALESCE(SUM(positions_inside_port), 0) AS covered_positions
        FROM ordered
        """,
        [port_radius_nm],
    )
    columns = [description[0] for description in cursor.description]
    result = {
        key: int(value)
        for key, value in zip(columns, cursor.fetchone())
    }
    result["inside_fact_count"] = inside_fact_count

    orphan_mmsi = 0
    if table_exists(con, "dim_vessel"):
        orphan_mmsi = int(
            con.execute(
                """
                SELECT count(*)
                FROM fact_port_calls c
                LEFT JOIN dim_vessel d ON d.mmsi = c.mmsi
                WHERE d.mmsi IS NULL
                """
            ).fetchone()[0]
        )
    result["orphan_mmsi"] = orphan_mmsi

    orphan_port_keys = 0
    if table_exists(con, "dim_port"):
        orphan_port_keys = int(
            con.execute(
                """
                SELECT count(*)
                FROM fact_port_calls c
                LEFT JOIN dim_port d ON d.port_key = c.port_key
                WHERE d.port_key IS NULL
                """
            ).fetchone()[0]
        )
    result["orphan_port_keys"] = orphan_port_keys

    hard_failures = (
        result["missing_ids"] > 0,
        result["duplicate_ids"] > 0,
        result["missing_keys"] > 0,
        result["missing_arrival"] > 0,
        result["missing_departure"] > 0,
        result["departure_before_arrival"] > 0,
        result["negative_duration"] > 0,
        result["duration_inconsistent"] > 0,
        result["invalid_position_count"] > 0,
        result["invalid_min_distance"] > 0,
        result["min_distance_beyond_radius"] > 0,
        result["negative_speed"] > 0,
        result["speed_order_inconsistent"] > 0,
        result["invalid_confidence"] > 0,
        result["invalid_method"] > 0,
        result["missing_is_open"] > 0,
        result["overlapping_calls"] > 0,
        result["open_with_later_call"] > 0,
        result["missing_arrival_coordinates"] > 0,
        result["inconsistent_departure_coordinates"] > 0,
        result["out_of_range_arrival"] > 0,
        result["out_of_range_departure"] > 0,
        result["invalid_destination_status"] > 0,
        result["missing_created_at"] > 0,
        result["orphan_mmsi"] > 0,
        result["orphan_port_keys"] > 0,
        result["covered_positions"] > result["inside_fact_count"],
    )
    if any(hard_failures):
        result["status"] = "FAIL"
    elif (
        result["rows"] == 0
        or result["single_position_calls"] > 0
        or result["unrealistic_dwell"] > 0
    ):
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']}; "
        f"vessels={result['vessels']}; "
        f"ports={result['ports']}; "
        f"open_calls={result['open_calls']}; "
        f"closed_calls={result['closed_calls']}; "
        f"high_confidence={result['high_confidence']}; "
        f"medium_confidence={result['medium_confidence']}; "
        f"low_confidence={result['low_confidence']}; "
        f"covered_positions={result['covered_positions']}; "
        f"inside_fact_count={result['inside_fact_count']}; "
        f"missing_ids={result['missing_ids']}; "
        f"duplicate_ids={result['duplicate_ids']}; "
        f"missing_keys={result['missing_keys']}; "
        f"missing_arrival={result['missing_arrival']}; "
        f"missing_departure={result['missing_departure']}; "
        f"departure_before_arrival={result['departure_before_arrival']}; "
        f"negative_duration={result['negative_duration']}; "
        f"duration_inconsistent={result['duration_inconsistent']}; "
        f"invalid_position_count={result['invalid_position_count']}; "
        f"single_position_calls={result['single_position_calls']}; "
        f"invalid_min_distance={result['invalid_min_distance']}; "
        f"min_distance_beyond_radius={result['min_distance_beyond_radius']}; "
        f"negative_speed={result['negative_speed']}; "
        f"speed_order_inconsistent={result['speed_order_inconsistent']}; "
        f"invalid_confidence={result['invalid_confidence']}; "
        f"invalid_method={result['invalid_method']}; "
        f"missing_is_open={result['missing_is_open']}; "
        f"overlapping_calls={result['overlapping_calls']}; "
        f"open_with_later_call={result['open_with_later_call']}; "
        f"unrealistic_dwell={result['unrealistic_dwell']}; "
        f"missing_arrival_coordinates="
        f"{result['missing_arrival_coordinates']}; "
        f"inconsistent_departure_coordinates="
        f"{result['inconsistent_departure_coordinates']}; "
        f"out_of_range_arrival={result['out_of_range_arrival']}; "
        f"out_of_range_departure={result['out_of_range_departure']}; "
        f"invalid_destination_status={result['invalid_destination_status']}; "
        f"destination_matched={result['destination_matched']}; "
        f"destination_unmatched={result['destination_unmatched']}; "
        f"destination_missing={result['destination_missing']}; "
        f"destination_invalid={result['destination_invalid']}; "
        f"missing_created_at={result['missing_created_at']}; "
        f"orphan_mmsi={result['orphan_mmsi']}; "
        f"orphan_port_keys={result['orphan_port_keys']}"
    )
    return result


def validate_dim_date(
    con: duckdb.DuckDBPyConnection,
    date_dim_start: Optional[date] = None,
    date_dim_end: Optional[date] = None,
) -> Dict[str, Any]:
    """Run the Phase 8 quality checks against ``dim_date``.

    The dimension is deterministic, so the checks are exact: every key must
    match its calendar date, every calendar attribute must agree with DuckDB's
    own date functions, and the configured range must be complete (no missing
    days).  ``date_key`` is YYYYMMDD, which makes the key/date agreement easy to
    verify.
    """
    if not table_exists(con, "dim_date"):
        return {
            "status": "MISSING",
            "rows": 0,
            "notes": "dim_date table does not exist",
        }

    cursor = con.execute(
        """
        SELECT
            count(*) AS rows,
            count(DISTINCT date_key) AS distinct_keys,
            count(DISTINCT date) AS distinct_dates,
            count(*) FILTER (
                WHERE date_key IS NULL OR date IS NULL
            ) AS missing_keys,
            count(*) - count(DISTINCT date_key) AS duplicate_keys,
            count(*) FILTER (
                WHERE date_key IS NOT NULL AND date IS NOT NULL
                  AND date_key <> CAST(strftime(date, '%Y%m%d') AS INTEGER)
            ) AS key_date_mismatch,
            count(*) FILTER (
                WHERE date_key IS NOT NULL AND (
                    date_key < 10000101 OR date_key > 99991231
                )
            ) AS out_of_range_keys,
            count(*) FILTER (
                WHERE year IS NULL OR quarter IS NULL OR month IS NULL
                   OR month_name IS NULL OR week IS NULL
                   OR day_of_month IS NULL OR day_of_week IS NULL
                   OR day_name IS NULL OR is_weekend IS NULL
            ) AS null_calendar_fields,
            count(*) FILTER (
                WHERE date IS NOT NULL
                  AND (
                        year         IS DISTINCT FROM year(date)
                     OR quarter      IS DISTINCT FROM quarter(date)
                     OR month        IS DISTINCT FROM month(date)
                     OR month_name   IS DISTINCT FROM monthname(date)
                     OR week         IS DISTINCT FROM weekofyear(date)
                     OR day_of_month IS DISTINCT FROM day(date)
                     OR day_of_week  IS DISTINCT FROM isodow(date)
                     OR day_name     IS DISTINCT FROM dayname(date)
                     OR is_weekend   IS DISTINCT FROM (isodow(date) >= 6)
                  )
            ) AS calendar_mismatch,
            count(*) FILTER (
                WHERE quarter NOT BETWEEN 1 AND 4
                   OR month NOT BETWEEN 1 AND 12
                   OR week NOT BETWEEN 1 AND 53
                   OR day_of_month NOT BETWEEN 1 AND 31
                   OR day_of_week NOT BETWEEN 1 AND 7
            ) AS invalid_calendar_values,
            min(date) AS min_date,
            max(date) AS max_date,
            min(date_key) AS min_date_key,
            max(date_key) AS max_date_key
        FROM dim_date
        """
    )
    columns = [description[0] for description in cursor.description]
    result: Dict[str, Any] = dict(zip(columns, cursor.fetchone()))
    result["rows"] = int(result["rows"])
    for key in (
        "distinct_keys",
        "distinct_dates",
        "missing_keys",
        "duplicate_keys",
        "key_date_mismatch",
        "out_of_range_keys",
        "null_calendar_fields",
        "calendar_mismatch",
        "invalid_calendar_values",
    ):
        result[key] = int(result[key])

    # Completeness against the configured range.  Without a range, use the
    # table's own span so an internal hole is still detected.
    if result["rows"] > 0 and result["min_date"] is not None:
        if date_dim_start is not None and date_dim_end is not None:
            expected_days = (date_dim_end - date_dim_start).days + 1
            result["expected_days"] = expected_days
            result["missing_days"] = expected_days - result["rows"]
            result["coverage_ok"] = (
                result["rows"] == expected_days
                and result["min_date"] == date_dim_start
                and result["max_date"] == date_dim_end
            )
        else:
            result["expected_days"] = (
                result["max_date"] - result["min_date"]
            ).days + 1
            result["missing_days"] = result["expected_days"] - result["rows"]
            result["coverage_ok"] = result["missing_days"] == 0
    else:
        result["expected_days"] = 0
        result["missing_days"] = 0
        result["coverage_ok"] = False

    hard_failures = (
        result["missing_keys"] > 0,
        result["duplicate_keys"] > 0,
        result["key_date_mismatch"] > 0,
        result["out_of_range_keys"] > 0,
        result["null_calendar_fields"] > 0,
        result["calendar_mismatch"] > 0,
        result["invalid_calendar_values"] > 0,
        result["rows"] > 0 and not result["coverage_ok"],
    )
    if any(hard_failures):
        result["status"] = "FAIL"
    elif result["rows"] == 0:
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']}; "
        f"expected_days={result['expected_days']}; "
        f"missing_days={result['missing_days']}; "
        f"min_date={result['min_date']}; "
        f"max_date={result['max_date']}; "
        f"missing_keys={result['missing_keys']}; "
        f"duplicate_keys={result['duplicate_keys']}; "
        f"key_date_mismatch={result['key_date_mismatch']}; "
        f"out_of_range_keys={result['out_of_range_keys']}; "
        f"null_calendar_fields={result['null_calendar_fields']}; "
        f"calendar_mismatch={result['calendar_mismatch']}; "
        f"invalid_calendar_values={result['invalid_calendar_values']}"
    )
    return result


def validate_daily_vessel_activity(
    con: duckdb.DuckDBPyConnection,
) -> Dict[str, Any]:
    """Run the Phase 8 quality checks against ``fact_daily_vessel_activity``.

    Beyond the per-row invariants (unique grain, non-negative metrics, speed
    order, a valid vessel and date key), the validator cross-checks the daily
    totals against their sources:

    * every position with a timestamp must be counted exactly once;
    * daily activity minutes must not exceed the Phase 6 timed segments;
    * daily signal-gap minutes must not exceed the Phase 4 gap intervals;
    * every port call must be counted on its arrival date.

    The activity/gap comparisons are one-sided on purpose.  A segment or gap
    that spans a day with no position has no daily row (the grain requires at
    least one position), so those minutes are legitimately absent; only an
    excess would mean double counting.
    """
    if not table_exists(con, "fact_daily_vessel_activity"):
        return {
            "status": "MISSING",
            "rows": 0,
            "notes": "fact_daily_vessel_activity table does not exist",
        }

    cursor = con.execute(
        """
        SELECT
            count(*) AS rows,
            count(DISTINCT mmsi) AS vessels,
            count(DISTINCT date_key) AS dates,
            min(date_key) AS min_date_key,
            max(date_key) AS max_date_key,
            count(*) FILTER (
                WHERE mmsi IS NULL OR date_key IS NULL
            ) AS missing_keys,
            count(*) FILTER (
                WHERE position_count IS NULL OR position_count < 1
            ) AS invalid_position_count,
            count(*) FILTER (
                WHERE distance_traveled_nm < 0
            ) AS negative_distance,
            count(*) FILTER (
                WHERE moving_minutes < 0
                   OR stationary_minutes < 0
                   OR slow_movement_minutes < 0
                   OR high_speed_minutes < 0
                   OR signal_gap_minutes < 0
            ) AS negative_minutes,
            count(*) FILTER (
                WHERE port_calls_count < 0 OR unique_ports_visited < 0
            ) AS negative_port_metrics,
            count(*) FILTER (
                WHERE unique_ports_visited > port_calls_count
            ) AS unique_exceeds_calls,
            count(*) FILTER (
                WHERE average_speed_knots < 0 OR maximum_speed_knots < 0
            ) AS negative_speed,
            count(*) FILTER (
                WHERE average_speed_knots IS NOT NULL
                  AND maximum_speed_knots IS NOT NULL
                  AND average_speed_knots > maximum_speed_knots + 1e-9
            ) AS speed_order_inconsistent,
            count(*) FILTER (WHERE created_at IS NULL) AS missing_created_at,
            COALESCE(SUM(position_count), 0) AS total_positions,
            COALESCE(
                SUM(
                    COALESCE(moving_minutes, 0.0)
                    + COALESCE(stationary_minutes, 0.0)
                    + COALESCE(slow_movement_minutes, 0.0)
                    + COALESCE(high_speed_minutes, 0.0)
                ), 0
            ) AS total_activity_minutes,
            COALESCE(SUM(signal_gap_minutes), 0) AS total_gap_minutes,
            COALESCE(SUM(port_calls_count), 0) AS total_port_calls
        FROM fact_daily_vessel_activity
        """
    )
    columns = [description[0] for description in cursor.description]
    result: Dict[str, Any] = dict(zip(columns, cursor.fetchone()))
    for key in (
        "rows",
        "vessels",
        "dates",
        "missing_keys",
        "invalid_position_count",
        "negative_distance",
        "negative_minutes",
        "negative_port_metrics",
        "unique_exceeds_calls",
        "negative_speed",
        "speed_order_inconsistent",
        "missing_created_at",
        "total_positions",
        "total_port_calls",
    ):
        result[key] = int(result[key])
    for key in ("total_activity_minutes", "total_gap_minutes"):
        result[key] = float(result[key])

    result["duplicate_grain"] = int(
        con.execute(
            """
            SELECT count(*)
            FROM (
                SELECT 1
                FROM fact_daily_vessel_activity
                GROUP BY mmsi, date_key
                HAVING count(*) > 1
            )
            """
        ).fetchone()[0]
    )

    orphan_mmsi = 0
    if table_exists(con, "dim_vessel"):
        orphan_mmsi = int(
            con.execute(
                """
                SELECT count(*)
                FROM fact_daily_vessel_activity f
                LEFT JOIN dim_vessel d ON d.mmsi = f.mmsi
                WHERE d.mmsi IS NULL
                """
            ).fetchone()[0]
        )
    result["orphan_mmsi"] = orphan_mmsi

    orphan_date_keys = 0
    if table_exists(con, "dim_date"):
        orphan_date_keys = int(
            con.execute(
                """
                SELECT count(*)
                FROM fact_daily_vessel_activity f
                LEFT JOIN dim_date d ON d.date_key = f.date_key
                WHERE f.date_key IS NOT NULL AND d.date_key IS NULL
                """
            ).fetchone()[0]
        )
    result["orphan_date_keys"] = orphan_date_keys

    positions_with_timestamp = 0
    positions_without_timestamp = 0
    if table_exists(con, "fact_position_reports"):
        row = con.execute(
            """
            SELECT
                count(*) FILTER (WHERE timestamp_utc IS NOT NULL),
                count(*) FILTER (WHERE timestamp_utc IS NULL)
            FROM fact_position_reports
            """
        ).fetchone()
        positions_with_timestamp = int(row[0])
        positions_without_timestamp = int(row[1])
    result["positions_without_timestamp"] = positions_without_timestamp
    result["positions_unaccounted"] = (
        positions_with_timestamp - result["total_positions"]
    )

    activity_minutes_source = 0.0
    if table_exists(con, "fact_vessel_activity"):
        activity_minutes_source = float(
            con.execute(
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
    result["activity_minutes_source"] = activity_minutes_source
    result["activity_minutes_excess"] = (
        result["total_activity_minutes"] - activity_minutes_source
    )

    gap_minutes_source = 0.0
    if table_exists(con, "fact_position_reports"):
        gap_minutes_source = float(
            con.execute(
                """
                SELECT COALESCE(
                    SUM(
                        date_diff(
                            'millisecond',
                            previous_timestamp_utc,
                            timestamp_utc
                        ) / 60000.0
                    ), 0.0
                )
                FROM fact_position_reports
                WHERE COALESCE(is_signal_gap, FALSE)
                  AND previous_timestamp_utc IS NOT NULL
                  AND timestamp_utc > previous_timestamp_utc
                """
            ).fetchone()[0]
        )
    result["gap_minutes_source"] = gap_minutes_source
    result["gap_minutes_excess"] = (
        result["total_gap_minutes"] - gap_minutes_source
    )

    port_calls_source = 0
    if table_exists(con, "fact_port_calls"):
        port_calls_source = int(
            con.execute("SELECT count(*) FROM fact_port_calls").fetchone()[0]
        )
    result["port_calls_source"] = port_calls_source
    result["port_calls_unaccounted"] = (
        port_calls_source - result["total_port_calls"]
    )

    tolerance = 1e-6
    hard_failures = (
        result["missing_keys"] > 0,
        result["duplicate_grain"] > 0,
        result["invalid_position_count"] > 0,
        result["negative_distance"] > 0,
        result["negative_minutes"] > 0,
        result["negative_port_metrics"] > 0,
        result["unique_exceeds_calls"] > 0,
        result["negative_speed"] > 0,
        result["speed_order_inconsistent"] > 0,
        result["missing_created_at"] > 0,
        result["orphan_mmsi"] > 0,
        result["orphan_date_keys"] > 0,
        result["positions_unaccounted"] != 0,
        result["activity_minutes_excess"] > tolerance,
        result["gap_minutes_excess"] > tolerance,
        result["port_calls_unaccounted"] != 0,
    )
    if any(hard_failures):
        result["status"] = "FAIL"
    elif result["rows"] == 0 or result["positions_without_timestamp"] > 0:
        result["status"] = "WARN"
    else:
        result["status"] = "PASS"

    result["notes"] = (
        f"rows={result['rows']}; "
        f"vessels={result['vessels']}; "
        f"dates={result['dates']}; "
        f"min_date_key={result['min_date_key']}; "
        f"max_date_key={result['max_date_key']}; "
        f"total_positions={result['total_positions']}; "
        f"positions_unaccounted={result['positions_unaccounted']}; "
        f"positions_without_timestamp="
        f"{result['positions_without_timestamp']}; "
        f"total_activity_minutes={result['total_activity_minutes']:.6f}; "
        f"activity_minutes_source={result['activity_minutes_source']:.6f}; "
        f"activity_minutes_excess={result['activity_minutes_excess']:.6f}; "
        f"total_gap_minutes={result['total_gap_minutes']:.6f}; "
        f"gap_minutes_source={result['gap_minutes_source']:.6f}; "
        f"gap_minutes_excess={result['gap_minutes_excess']:.6f}; "
        f"total_port_calls={result['total_port_calls']}; "
        f"port_calls_source={result['port_calls_source']}; "
        f"port_calls_unaccounted={result['port_calls_unaccounted']}; "
        f"duplicate_grain={result['duplicate_grain']}; "
        f"missing_keys={result['missing_keys']}; "
        f"invalid_position_count={result['invalid_position_count']}; "
        f"negative_distance={result['negative_distance']}; "
        f"negative_minutes={result['negative_minutes']}; "
        f"negative_port_metrics={result['negative_port_metrics']}; "
        f"unique_exceeds_calls={result['unique_exceeds_calls']}; "
        f"negative_speed={result['negative_speed']}; "
        f"speed_order_inconsistent={result['speed_order_inconsistent']}; "
        f"missing_created_at={result['missing_created_at']}; "
        f"orphan_mmsi={result['orphan_mmsi']}; "
        f"orphan_date_keys={result['orphan_date_keys']}"
    )
    return result


def _compute_window(
    con: duckdb.DuckDBPyConnection, full_refresh: bool
) -> tuple[datetime, datetime]:
    """Return the Bronze window ``[from_ts, to_ts]`` to process this run."""
    from_ts = EPOCH
    if not full_refresh and table_exists(con, "transform_state"):
        row = con.execute(
            "SELECT last_received_at FROM transform_state WHERE pipeline = ?",
            [PIPELINE_NAME],
        ).fetchone()
        if row and row[0] is not None:
            from_ts = row[0]

    to_ts = con.execute("SELECT max(received_at) FROM raw_ais_stream").fetchone()[0]
    if to_ts is None:
        to_ts = from_ts
    elif to_ts < from_ts:
        # Bronze was pruned or rewound behind the watermark. Processing an
        # empty/reversed window would silently move the watermark backwards,
        # so clamp it and make the condition visible.
        LOG.warning(
            "Bronze max(received_at)=%s is behind the watermark %s; clamping.",
            to_ts,
            from_ts,
        )
        to_ts = from_ts
    return from_ts, to_ts


def _store_watermark(con: duckdb.DuckDBPyConnection, to_ts: datetime) -> None:
    con.execute(
        """
        INSERT INTO transform_state (pipeline, last_received_at, updated_at)
        VALUES (?, ?, CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP))
        ON CONFLICT (pipeline) DO UPDATE SET
            last_received_at = EXCLUDED.last_received_at,
            updated_at       = EXCLUDED.updated_at
        """,
        [PIPELINE_NAME, to_ts],
    )


def _movement_thresholds(
    gap_threshold_minutes: Optional[float] = None,
    max_plausible_speed_knots: Optional[float] = None,
) -> tuple[float, float]:
    """Resolve the Phase 4 thresholds from arguments, the environment or defaults."""
    if gap_threshold_minutes is None:
        gap_threshold_minutes = float(
            os.environ.get(
                "AIS_GAP_THRESHOLD_MINUTES",
                settings.DEFAULT_AIS_GAP_THRESHOLD_MINUTES,
            )
        )
    if max_plausible_speed_knots is None:
        max_plausible_speed_knots = float(
            os.environ.get(
                "AIS_MAX_PLAUSIBLE_SPEED_KNOTS",
                settings.DEFAULT_AIS_MAX_PLAUSIBLE_SPEED_KNOTS,
            )
        )

    if gap_threshold_minutes < 0:
        raise ValueError("AIS_GAP_THRESHOLD_MINUTES must be >= 0")
    if max_plausible_speed_knots <= 0:
        raise ValueError("AIS_MAX_PLAUSIBLE_SPEED_KNOTS must be > 0")
    return float(gap_threshold_minutes), float(max_plausible_speed_knots)


def _movement_marker_present(con: duckdb.DuckDBPyConnection) -> bool:
    if not table_exists(con, "transform_state"):
        return False
    row = con.execute(
        "SELECT 1 FROM transform_state WHERE pipeline = ?", [MOVEMENT_MARKER]
    ).fetchone()
    return row is not None


def _store_movement_marker(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        """
        INSERT INTO transform_state (pipeline, last_received_at, updated_at)
        VALUES (?, NULL, CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP))
        ON CONFLICT (pipeline) DO NOTHING
        """,
        [MOVEMENT_MARKER],
    )


def _ensure_movement_metrics(
    con: duckdb.DuckDBPyConnection,
    *,
    before_fact_count: int,
    scope_ready: bool,
    gap_threshold_minutes: float,
    max_plausible_speed_knots: float,
    log: logging.Logger,
) -> Dict[str, Any]:
    """Run the Phase 4 movement step, with a one-time backfill for legacy facts.

    ``scope_ready`` is true when ``30_gold_load.sql`` has already created
    ``_movement_scope`` from the MMSIs that received new facts.  The first run
    against a database that already has facts (the upgrade path) ignores that
    scope and recomputes every MMSI once, then records ``MOVEMENT_MARKER`` so
    later runs only touch the affected MMSIs.
    """
    marker_present = _movement_marker_present(con)
    needs_backfill = before_fact_count > 0 and not marker_present

    if needs_backfill:
        log.info(
            "Backfilling position movement metrics for %d existing facts",
            before_fact_count,
        )
        con.execute(
            "CREATE OR REPLACE TEMP TABLE _movement_scope AS "
            "SELECT DISTINCT mmsi FROM fact_position_reports"
        )
    elif not scope_ready:
        con.execute(
            "CREATE OR REPLACE TEMP TABLE _movement_scope AS "
            "SELECT CAST(NULL AS VARCHAR) AS mmsi WHERE FALSE"
        )

    log.debug("Executing %s", MOVEMENT_SQL)
    con.execute(read_sql(MOVEMENT_SQL))

    if not marker_present:
        _store_movement_marker(con)

    return validate_position_movement(
        con, gap_threshold_minutes, max_plausible_speed_knots
    )


def _maritime_area_reference_signature(
    con: duckdb.DuckDBPyConnection,
) -> Optional[datetime]:
    """Return a timestamp that changes whenever the area reference reloads.

    ``reference.py`` records the load time in ``reference_dataset_metadata``;
    that is the primary signature.  Databases without the metadata table (for
    example the focused test fixtures) fall back to the newest
    ``dim_maritime_area.source_loaded_at``.  The value is stored in
    ``transform_state.last_received_at`` for the Phase 5 marker.
    """
    if table_exists(con, "reference_dataset_metadata"):
        row = con.execute(
            "SELECT loaded_at FROM reference_dataset_metadata "
            "WHERE dataset_name = 'marine_regions_areas'"
        ).fetchone()
        if row is not None and row[0] is not None:
            return row[0]

    if table_exists(con, "dim_maritime_area"):
        row = con.execute(
            "SELECT max(source_loaded_at) FROM dim_maritime_area"
        ).fetchone()
        if row is not None:
            return row[0]
    return None


def _maritime_area_marker_state(
    con: duckdb.DuckDBPyConnection,
) -> tuple[bool, Optional[datetime]]:
    """Return ``(marker_present, stored_reference_signature)``."""
    if not table_exists(con, "transform_state"):
        return False, None
    row = con.execute(
        "SELECT last_received_at FROM transform_state WHERE pipeline = ?",
        [MARITIME_AREA_MARKER],
    ).fetchone()
    if row is None:
        return False, None
    return True, row[0]


def _store_maritime_area_marker(
    con: duckdb.DuckDBPyConnection, signature: Optional[datetime]
) -> None:
    con.execute(
        """
        INSERT INTO transform_state (pipeline, last_received_at, updated_at)
        VALUES (?, ?, CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP))
        ON CONFLICT (pipeline) DO UPDATE SET
            last_received_at = EXCLUDED.last_received_at,
            updated_at       = EXCLUDED.updated_at
        """,
        [MARITIME_AREA_MARKER, signature],
    )


def _ensure_maritime_area_enrichment(
    con: duckdb.DuckDBPyConnection,
    *,
    before_fact_count: int,
    scope_ready: bool,
    log: logging.Logger,
) -> Dict[str, Any]:
    """Run the Phase 5 spatial step, with backfill and reference-reload handling.

    ``scope_ready`` is true when ``30_gold_load.sql`` has left
    ``_position_candidates`` populated.  A normal incremental run enriches only
    those facts.  Two situations widen the scope to every fact:

    * the first run against a database that already has facts (upgrade path),
      tracked by ``MARITIME_AREA_MARKER``;
    * a reference reload, detected by a changed load timestamp.  This also
      repairs keys left behind when ``dim_maritime_area`` drops a stale area.
    """
    if not table_exists(con, "silver_maritime_areas") or not table_exists(
        con, "dim_maritime_area"
    ):
        return validate_position_maritime_area(con)

    if not table_has_column(con, "silver_maritime_areas", "geometry"):
        log.warning(
            "silver_maritime_areas has no geometry column - "
            "spatial enrichment skipped."
        )
        return validate_position_maritime_area(con)

    reference_rows = int(
        con.execute("SELECT count(*) FROM dim_maritime_area").fetchone()[0]
    )
    if reference_rows == 0:
        log.warning(
            "dim_maritime_area is empty - spatial enrichment skipped."
        )
        return validate_position_maritime_area(con)

    if not reference.ensure_spatial(con, allow_install=True, log=log):
        log.warning(
            "DuckDB spatial extension unavailable - spatial enrichment skipped."
        )
        return validate_position_maritime_area(con)

    signature = _maritime_area_reference_signature(con)
    marker_present, stored_signature = _maritime_area_marker_state(con)
    needs_backfill = before_fact_count > 0 and not marker_present
    reference_changed = marker_present and signature != stored_signature

    if needs_backfill:
        log.info(
            "Backfilling maritime area keys for %d existing facts",
            before_fact_count,
        )
        scope_sql = "SELECT report_id FROM fact_position_reports"
    elif reference_changed:
        log.info(
            "Maritime area reference changed - re-enriching all position facts"
        )
        scope_sql = "SELECT report_id FROM fact_position_reports"
    elif scope_ready:
        scope_sql = """
            SELECT DISTINCT f.report_id
            FROM fact_position_reports f
            JOIN _position_candidates c
              ON f.mmsi = c.mmsi
             AND f.timestamp_utc = c.timestamp_utc
             AND f.latitude IS NOT DISTINCT FROM c.latitude
             AND f.longitude IS NOT DISTINCT FROM c.longitude
        """
    else:
        scope_sql = "SELECT CAST(NULL AS BIGINT) AS report_id WHERE FALSE"

    con.execute(
        "CREATE OR REPLACE TEMP TABLE _spatial_scope AS " + scope_sql
    )
    log.debug("Executing %s", MARITIME_AREA_SQL)
    con.execute(read_sql(MARITIME_AREA_SQL))
    _store_maritime_area_marker(con, signature)
    return validate_position_maritime_area(con)


def _activity_thresholds(
    stationary_max_knots: Optional[float] = None,
    slow_max_knots: Optional[float] = None,
    high_speed_min_knots: Optional[float] = None,
) -> tuple[float, float, float]:
    """Resolve the Phase 6 activity boundaries from arguments, env or defaults.

    The boundaries must be non-decreasing so the four speed bands stay
    ordered.  Equal boundaries are allowed; a band can be empty, which is a
    valid (if unusual) configuration.
    """
    if stationary_max_knots is None:
        stationary_max_knots = float(
            os.environ.get(
                "AIS_ACTIVITY_STATIONARY_MAX_KNOTS",
                settings.DEFAULT_AIS_ACTIVITY_STATIONARY_MAX_KNOTS,
            )
        )
    if slow_max_knots is None:
        slow_max_knots = float(
            os.environ.get(
                "AIS_ACTIVITY_SLOW_MAX_KNOTS",
                settings.DEFAULT_AIS_ACTIVITY_SLOW_MAX_KNOTS,
            )
        )
    if high_speed_min_knots is None:
        high_speed_min_knots = float(
            os.environ.get(
                "AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS",
                settings.DEFAULT_AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS,
            )
        )

    if stationary_max_knots < 0:
        raise ValueError("AIS_ACTIVITY_STATIONARY_MAX_KNOTS must be >= 0")
    if slow_max_knots < stationary_max_knots:
        raise ValueError(
            "AIS_ACTIVITY_SLOW_MAX_KNOTS must be >= "
            "AIS_ACTIVITY_STATIONARY_MAX_KNOTS"
        )
    if high_speed_min_knots < slow_max_knots:
        raise ValueError(
            "AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS must be >= "
            "AIS_ACTIVITY_SLOW_MAX_KNOTS"
        )
    return (
        float(stationary_max_knots),
        float(slow_max_knots),
        float(high_speed_min_knots),
    )


def _activity_signature(
    stationary_max_knots: float,
    slow_max_knots: float,
    high_speed_min_knots: float,
) -> datetime:
    """Return a stable TIMESTAMP signature for the activity thresholds.

    ``transform_state`` only has a TIMESTAMP payload, so the signature is
    encoded as an opaque timestamp derived from a SHA-256 of the three
    boundaries.  It is NOT a real time; its only purpose is to detect a
    configuration change and trigger a full re-segmentation.  ``updated_at``
    on the marker row records when it was written.
    """
    payload = (
        f"{stationary_max_knots:.6f}|"
        f"{slow_max_knots:.6f}|"
        f"{high_speed_min_knots:.6f}"
    )
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return EPOCH + timedelta(seconds=int(digest[:8], 16))


def _activity_marker_state(
    con: duckdb.DuckDBPyConnection,
) -> tuple[bool, Optional[datetime]]:
    """Return ``(marker_present, stored_threshold_signature)``."""
    if not table_exists(con, "transform_state"):
        return False, None
    row = con.execute(
        "SELECT last_received_at FROM transform_state WHERE pipeline = ?",
        [ACTIVITY_MARKER],
    ).fetchone()
    if row is None:
        return False, None
    return True, row[0]


def _store_activity_marker(
    con: duckdb.DuckDBPyConnection, signature: datetime
) -> None:
    con.execute(
        """
        INSERT INTO transform_state (pipeline, last_received_at, updated_at)
        VALUES (?, ?, CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP))
        ON CONFLICT (pipeline) DO UPDATE SET
            last_received_at = EXCLUDED.last_received_at,
            updated_at       = EXCLUDED.updated_at
        """,
        [ACTIVITY_MARKER, signature],
    )


def _ensure_vessel_activity(
    con: duckdb.DuckDBPyConnection,
    *,
    before_fact_count: int,
    scope_ready: bool,
    stationary_max_knots: float,
    slow_max_knots: float,
    high_speed_min_knots: float,
    log: logging.Logger,
) -> Dict[str, Any]:
    """Run the Phase 6 segmentation step, with backfill and config handling.

    ``scope_ready`` is true when ``30_gold_load.sql`` has left
    ``_position_candidates`` populated.  A normal incremental run rebuilds only
    the segments of vessels that received new facts.  Two situations widen the
    scope to every vessel:

    * the first run against a database that already has facts (upgrade path),
      tracked by ``ACTIVITY_MARKER``;
    * a change to any activity threshold, detected by comparing the stored
      signature with the current one.

    A full refresh takes a third path: it drops the table and the marker, so
    the next run starts from an empty table and segments the new facts.

    Rebuilding a whole vessel is necessary because a late-arriving observation
    can change segment boundaries anywhere in that vessel's history.
    """
    if not table_exists(con, "fact_position_reports"):
        return validate_vessel_activity(con)

    signature = _activity_signature(
        stationary_max_knots, slow_max_knots, high_speed_min_knots
    )
    marker_present, stored_signature = _activity_marker_state(con)
    needs_backfill = before_fact_count > 0 and not marker_present
    config_changed = marker_present and signature != stored_signature

    if needs_backfill:
        log.info(
            "Backfilling vessel activity segments for %d existing facts",
            before_fact_count,
        )
        scope_sql = "SELECT DISTINCT mmsi FROM fact_position_reports"
    elif config_changed:
        log.info(
            "Vessel activity thresholds changed - re-segmenting all position facts"
        )
        scope_sql = "SELECT DISTINCT mmsi FROM fact_position_reports"
    elif scope_ready:
        scope_sql = "SELECT DISTINCT mmsi FROM _position_candidates"
    else:
        scope_sql = "SELECT CAST(NULL AS VARCHAR) AS mmsi WHERE FALSE"

    con.execute("CREATE OR REPLACE TEMP TABLE _activity_scope AS " + scope_sql)
    log.debug("Executing %s", ACTIVITY_SQL)
    con.execute(read_sql(ACTIVITY_SQL))
    _store_activity_marker(con, signature)
    return validate_vessel_activity(con)


def _port_thresholds(
    port_radius_nm: Optional[float] = None,
    min_port_dwell_minutes: Optional[float] = None,
    port_area_radius_nm: Optional[float] = None,
    destination_match_radius_nm: Optional[float] = None,
) -> tuple[float, float, float, float]:
    """Resolve the Phase 7 port thresholds from arguments, env or defaults.

    The detection and area radii must be strictly positive.  A zero dwell is
    allowed and means that a single observation can become a LOW-confidence
    call; the default is deliberately larger so passing traffic is not mistaken
    for a visit.  A zero destination radius disables the distance fallback and
    leaves only exact code/name matches.
    """
    if port_radius_nm is None:
        port_radius_nm = float(
            os.environ.get(
                "AIS_PORT_DETECTION_RADIUS_NM",
                settings.DEFAULT_AIS_PORT_DETECTION_RADIUS_NM,
            )
        )
    if min_port_dwell_minutes is None:
        min_port_dwell_minutes = float(
            os.environ.get(
                "AIS_MIN_PORT_DWELL_MINUTES",
                settings.DEFAULT_AIS_MIN_PORT_DWELL_MINUTES,
            )
        )
    if port_area_radius_nm is None:
        port_area_radius_nm = float(
            os.environ.get(
                "AIS_PORT_AREA_RADIUS_NM",
                settings.DEFAULT_AIS_PORT_AREA_RADIUS_NM,
            )
        )
    if destination_match_radius_nm is None:
        destination_match_radius_nm = float(
            os.environ.get(
                "AIS_DESTINATION_MATCH_RADIUS_NM",
                settings.DEFAULT_AIS_DESTINATION_MATCH_RADIUS_NM,
            )
        )

    if port_radius_nm <= 0:
        raise ValueError("AIS_PORT_DETECTION_RADIUS_NM must be > 0")
    if min_port_dwell_minutes < 0:
        raise ValueError("AIS_MIN_PORT_DWELL_MINUTES must be >= 0")
    if port_area_radius_nm <= 0:
        raise ValueError("AIS_PORT_AREA_RADIUS_NM must be > 0")
    if destination_match_radius_nm < 0:
        raise ValueError("AIS_DESTINATION_MATCH_RADIUS_NM must be >= 0")
    return (
        float(port_radius_nm),
        float(min_port_dwell_minutes),
        float(port_area_radius_nm),
        float(destination_match_radius_nm),
    )


def _port_reference_signature(
    con: duckdb.DuckDBPyConnection,
) -> Optional[str]:
    """Return a content signature of the port reference, or ``None``.

    The signature hashes the business columns that enrichment actually reads
    (code, name, country and coordinates) instead of the loader's
    ``source_loaded_at`` timestamp.  A reference reload that adds, removes or
    changes ports therefore invalidates the Phase 7 and Phase 8 markers even
    when the timestamp does not advance.  Conversely, a reload that only
    refreshes the timestamp (or a column enrichment does not read, such as the
    broad Upply zone) does **not** force a needless full rebuild.

    ``bit_xor`` is an order-independent aggregate, so the value depends on the
    set of rows rather than their physical order.  ``dim_port.port_code`` is
    unique, so no row can cancel another.
    """
    if not table_exists(con, "dim_port"):
        return None
    row = con.execute(
        """
        SELECT bit_xor(hash(
            port_code,
            port_name,
            country_code,
            latitude,
            longitude
        ))
        FROM dim_port
        """
    ).fetchone()
    if row is None or row[0] is None:
        return None
    return f"ports:{int(row[0]):016x}"


def _config_signature(*parts: Any) -> datetime:
    """Return a stable TIMESTAMP signature for a derived-table configuration.

    Like the Phase 6 activity signature, this is an opaque timestamp derived
    from a SHA-256 of the inputs.  It is not a real time; ``updated_at`` on the
    marker row records when the marker was written.  The phases share this
    helper so a marker can fingerprint any combination of thresholds,
    reference versions and date ranges.
    """
    payload = "|".join("none" if part is None else str(part) for part in parts)
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    return EPOCH + timedelta(seconds=int(digest[:8], 16))


def _marker_state(
    con: duckdb.DuckDBPyConnection, marker: str
) -> tuple[bool, Optional[datetime]]:
    """Return ``(marker_present, stored_signature)`` for a transform marker."""
    if not table_exists(con, "transform_state"):
        return False, None
    row = con.execute(
        "SELECT last_received_at FROM transform_state WHERE pipeline = ?",
        [marker],
    ).fetchone()
    if row is None:
        return False, None
    return True, row[0]


def _store_marker(
    con: duckdb.DuckDBPyConnection, marker: str, signature: datetime
) -> None:
    con.execute(
        """
        INSERT INTO transform_state (pipeline, last_received_at, updated_at)
        VALUES (?, ?, CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP))
        ON CONFLICT (pipeline) DO UPDATE SET
            last_received_at = EXCLUDED.last_received_at,
            updated_at       = EXCLUDED.updated_at
        """,
        [marker, signature],
    )


def _ensure_position_port(
    con: duckdb.DuckDBPyConnection,
    *,
    before_fact_count: int,
    scope_ready: bool,
    port_radius_nm: float,
    log: logging.Logger,
) -> Dict[str, Any]:
    """Run the Phase 7 proximity step, with backfill and radius handling.

    ``scope_ready`` is true when ``30_gold_load.sql`` left
    ``_position_candidates`` populated.  A normal incremental run enriches only
    those facts.  Two situations widen the scope to every fact:

    * the first Phase 7 run against a database that already has facts, tracked
      by ``PORT_OBSERVATION_MARKER``;
    * a radius change or a port-reference content change, detected by the
      marker signature (radius + content signature of ``dim_port``).

    The SQL itself is idempotent: scoped facts without a match are reset, so a
    smaller radius clears stale keys.
    """
    if not table_exists(con, "fact_position_reports") or not table_exists(
        con, "dim_port"
    ):
        return validate_position_port(con, port_radius_nm)

    reference = _port_reference_signature(con)
    signature = _config_signature(f"{port_radius_nm:.6f}", reference)
    marker_present, stored_signature = _marker_state(
        con, PORT_OBSERVATION_MARKER
    )
    needs_backfill = before_fact_count > 0 and not marker_present
    config_changed = marker_present and signature != stored_signature

    if needs_backfill:
        log.info(
            "Backfilling port proximity for %d existing facts",
            before_fact_count,
        )
        scope_sql = "SELECT report_id FROM fact_position_reports"
    elif config_changed:
        log.info(
            "Port radius or reference changed - re-enriching all position facts"
        )
        scope_sql = "SELECT report_id FROM fact_position_reports"
    elif scope_ready:
        scope_sql = """
            SELECT DISTINCT f.report_id
            FROM fact_position_reports f
            JOIN _position_candidates c
              ON f.mmsi = c.mmsi
             AND f.timestamp_utc = c.timestamp_utc
             AND f.latitude IS NOT DISTINCT FROM c.latitude
             AND f.longitude IS NOT DISTINCT FROM c.longitude
        """
    else:
        scope_sql = "SELECT CAST(NULL AS BIGINT) AS report_id WHERE FALSE"

    con.execute("CREATE OR REPLACE TEMP TABLE _port_scope AS " + scope_sql)
    log.debug("Executing %s", PORT_OBSERVATION_SQL)
    con.execute(read_sql(PORT_OBSERVATION_SQL))
    _store_marker(con, PORT_OBSERVATION_MARKER, signature)
    return validate_position_port(con, port_radius_nm)


def _ensure_port_calls(
    con: duckdb.DuckDBPyConnection,
    *,
    before_fact_count: int,
    scope_ready: bool,
    port_radius_nm: float,
    min_port_dwell_minutes: float,
    port_area_radius_nm: float,
    destination_match_radius_nm: float,
    log: logging.Logger,
) -> Dict[str, Any]:
    """Run the Phase 7 port-call step, with backfill and config handling.

    A normal incremental run rebuilds every call of the vessels that received
    new facts.  The whole vessel is rebuilt because a new observation can open,
    extend or close its latest visit.

    Three situations widen the scope to every vessel:

    * the first Phase 7 run against a database that already has facts, tracked
      by ``PORT_CALLS_MARKER``;
    * a radius, dwell, port-area or destination-radius change, or a
      port-reference content change, detected by the marker signature.

    The observation marker is independent: a dwell-only change leaves the
    proximity columns alone and only re-derives the calls.
    """
    if not table_exists(con, "fact_position_reports") or not table_exists(
        con, "fact_port_calls"
    ):
        return validate_port_calls(con, port_radius_nm)

    reference = _port_reference_signature(con)
    signature = _config_signature(
        f"{port_radius_nm:.6f}",
        f"{min_port_dwell_minutes:.6f}",
        f"{port_area_radius_nm:.6f}",
        f"{destination_match_radius_nm:.6f}",
        reference,
    )
    marker_present, stored_signature = _marker_state(
        con, PORT_CALLS_MARKER
    )
    needs_backfill = before_fact_count > 0 and not marker_present
    config_changed = marker_present and signature != stored_signature

    if needs_backfill:
        log.info(
            "Backfilling port calls for %d existing facts",
            before_fact_count,
        )
        scope_sql = "SELECT DISTINCT mmsi FROM fact_position_reports"
    elif config_changed:
        log.info(
            "Port radius, dwell, port area, destination radius or reference "
            "changed - rebuilding all port calls"
        )
        scope_sql = "SELECT DISTINCT mmsi FROM fact_position_reports"
    elif scope_ready:
        scope_sql = "SELECT DISTINCT mmsi FROM _position_candidates"
    else:
        scope_sql = "SELECT CAST(NULL AS VARCHAR) AS mmsi WHERE FALSE"

    con.execute(
        "CREATE OR REPLACE TEMP TABLE _port_call_scope AS " + scope_sql
    )
    log.debug("Executing %s", PORT_CALLS_SQL)
    con.execute(read_sql(PORT_CALLS_SQL))
    _store_marker(con, PORT_CALLS_MARKER, signature)
    return validate_port_calls(con, port_radius_nm)


def _parse_date_value(name: str, value: str) -> date:
    """Parse an ISO date from the environment with a helpful error."""
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(
            f"{name} must be an ISO date (YYYY-MM-DD), got {value!r}"
        ) from exc


def _date_thresholds(
    date_dim_start: Optional[date] = None,
    date_dim_end: Optional[date] = None,
) -> tuple[date, date]:
    """Resolve the Phase 8 date-dimension range from arguments, env or defaults."""
    if date_dim_start is None:
        raw_start = os.environ.get("AIS_DATE_DIM_START")
        date_dim_start = (
            _parse_date_value("AIS_DATE_DIM_START", raw_start)
            if raw_start
            else settings.DEFAULT_DATE_DIM_START
        )
    if date_dim_end is None:
        raw_end = os.environ.get("AIS_DATE_DIM_END")
        date_dim_end = (
            _parse_date_value("AIS_DATE_DIM_END", raw_end)
            if raw_end
            else settings.DEFAULT_DATE_DIM_END
        )

    # ``datetime`` is a ``date`` subclass; normalise it so comparisons and
    # ``isoformat`` reflect a calendar day rather than a timestamp.
    if isinstance(date_dim_start, datetime):
        date_dim_start = date_dim_start.date()
    if isinstance(date_dim_end, datetime):
        date_dim_end = date_dim_end.date()
    if date_dim_start > date_dim_end:
        raise ValueError(
            "AIS_DATE_DIM_START must be on or before AIS_DATE_DIM_END "
            f"({date_dim_start} > {date_dim_end})"
        )
    return date_dim_start, date_dim_end


def _ensure_dim_date(
    con: duckdb.DuckDBPyConnection,
    *,
    date_dim_start: date,
    date_dim_end: date,
    log: logging.Logger,
) -> Dict[str, Any]:
    """Generate ``dim_date`` for the configured range when needed.

    The dimension is deterministic, so it is only rebuilt when the range
    signature changes, the table is empty, or its content no longer matches the
    configured range.  A normal incremental run leaves it untouched.
    """
    if not table_exists(con, "dim_date"):
        return validate_dim_date(con, date_dim_start, date_dim_end)

    expected_days = (date_dim_end - date_dim_start).days + 1
    signature = _config_signature(
        date_dim_start.isoformat(), date_dim_end.isoformat()
    )
    marker_present, stored_signature = _marker_state(con, DATE_DIM_MARKER)
    rows, min_date, max_date = con.execute(
        "SELECT count(*), min(date), max(date) FROM dim_date"
    ).fetchone()
    rows = int(rows)
    content_ok = (
        rows == expected_days
        and min_date == date_dim_start
        and max_date == date_dim_end
    )

    if not marker_present:
        log.info(
            "Generating dim_date for %s .. %s", date_dim_start, date_dim_end
        )
    elif signature != stored_signature:
        log.info(
            "Date range changed - regenerating dim_date for %s .. %s",
            date_dim_start,
            date_dim_end,
        )
    elif not content_ok:
        log.warning(
            "dim_date content does not match its configured range - "
            "regenerating for %s .. %s",
            date_dim_start,
            date_dim_end,
        )

    if not marker_present or signature != stored_signature or not content_ok:
        log.debug("Executing %s", DATE_DIM_SQL)
        con.execute(read_sql(DATE_DIM_SQL))
        _store_marker(con, DATE_DIM_MARKER, signature)

    return validate_dim_date(con, date_dim_start, date_dim_end)


def _ensure_daily_activity(
    con: duckdb.DuckDBPyConnection,
    *,
    before_fact_count: int,
    scope_ready: bool,
    stationary_max_knots: float,
    slow_max_knots: float,
    high_speed_min_knots: float,
    port_radius_nm: float,
    min_port_dwell_minutes: float,
    port_area_radius_nm: float,
    destination_match_radius_nm: float,
    date_dim_start: date,
    date_dim_end: date,
    log: logging.Logger,
) -> Dict[str, Any]:
    """Run the Phase 8 daily aggregation, with backfill and config handling.

    ``scope_ready`` is true when ``30_gold_load.sql`` left
    ``_position_candidates`` populated.  A normal incremental run rebuilds only
    the daily rows of vessels that received new facts.  Three situations widen
    the scope to every vessel:

    * the first Phase 8 run against a database that already has facts, tracked
      by ``DAILY_ACTIVITY_MARKER``;
    * a change to any activity threshold, port threshold (including the port
      area and destination radii), port reference or date range, detected by
      the marker signature.

    Rebuilding a whole vessel is necessary because a late-arriving observation
    can change the distance, activity boundary, signal gap or port call of any
    day in that vessel's history.
    """
    if not table_exists(con, "fact_position_reports") or not table_exists(
        con, "fact_daily_vessel_activity"
    ):
        return validate_daily_vessel_activity(con)

    reference = _port_reference_signature(con)
    signature = _config_signature(
        f"{stationary_max_knots:.6f}",
        f"{slow_max_knots:.6f}",
        f"{high_speed_min_knots:.6f}",
        f"{port_radius_nm:.6f}",
        f"{min_port_dwell_minutes:.6f}",
        f"{port_area_radius_nm:.6f}",
        f"{destination_match_radius_nm:.6f}",
        reference,
        date_dim_start.isoformat(),
        date_dim_end.isoformat(),
    )
    marker_present, stored_signature = _marker_state(
        con, DAILY_ACTIVITY_MARKER
    )
    needs_backfill = before_fact_count > 0 and not marker_present
    config_changed = marker_present and signature != stored_signature

    if needs_backfill:
        log.info(
            "Backfilling daily vessel activity for %d existing facts",
            before_fact_count,
        )
        scope_sql = "SELECT DISTINCT mmsi FROM fact_position_reports"
    elif config_changed:
        log.info(
            "Daily activity configuration changed - rebuilding all daily rows"
        )
        scope_sql = "SELECT DISTINCT mmsi FROM fact_position_reports"
    elif scope_ready:
        scope_sql = "SELECT DISTINCT mmsi FROM _position_candidates"
    else:
        scope_sql = "SELECT CAST(NULL AS VARCHAR) AS mmsi WHERE FALSE"

    con.execute("CREATE OR REPLACE TEMP TABLE _daily_scope AS " + scope_sql)
    log.debug("Executing %s", DAILY_ACTIVITY_SQL)
    con.execute(read_sql(DAILY_ACTIVITY_SQL))
    _store_marker(con, DAILY_ACTIVITY_MARKER, signature)
    return validate_daily_vessel_activity(con)


# --------------------------------------------------------------------------- #
# Transform
# --------------------------------------------------------------------------- #


def run_transform(
    con: duckdb.DuckDBPyConnection,
    *,
    full_refresh: bool = False,
    gap_threshold_minutes: Optional[float] = None,
    max_plausible_speed_knots: Optional[float] = None,
    activity_stationary_max_knots: Optional[float] = None,
    activity_slow_max_knots: Optional[float] = None,
    activity_high_speed_min_knots: Optional[float] = None,
    port_detection_radius_nm: Optional[float] = None,
    min_port_dwell_minutes: Optional[float] = None,
    port_area_radius_nm: Optional[float] = None,
    destination_match_radius_nm: Optional[float] = None,
    date_dim_start: Optional[date] = None,
    date_dim_end: Optional[date] = None,
    log: logging.Logger = LOG,
) -> Dict[str, Any]:
    """Run the Bronze -> Silver -> Gold transform on ``con``.

    The whole run is wrapped in a single transaction so a failure part-way
    through never advances the watermark or leaves a half-built Gold layer.

    ``gap_threshold_minutes`` and ``max_plausible_speed_knots`` override the
    Phase 4 movement thresholds.  When omitted they come from
    ``AIS_GAP_THRESHOLD_MINUTES`` / ``AIS_MAX_PLAUSIBLE_SPEED_KNOTS``, then
    from the defaults in ``settings.py``.

    ``activity_stationary_max_knots``, ``activity_slow_max_knots`` and
    ``activity_high_speed_min_knots`` override the Phase 6 activity boundaries.
    When omitted they come from ``AIS_ACTIVITY_STATIONARY_MAX_KNOTS`` /
    ``AIS_ACTIVITY_SLOW_MAX_KNOTS`` / ``AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS``,
    then from the defaults in ``settings.py``.

    ``port_detection_radius_nm``, ``min_port_dwell_minutes``,
    ``port_area_radius_nm`` and ``destination_match_radius_nm`` override the
    Phase 7 port thresholds.  When omitted they come from
    ``AIS_PORT_DETECTION_RADIUS_NM`` / ``AIS_MIN_PORT_DWELL_MINUTES`` /
    ``AIS_PORT_AREA_RADIUS_NM`` / ``AIS_DESTINATION_MATCH_RADIUS_NM``, then from
    the defaults in ``settings.py``.

    ``date_dim_start`` and ``date_dim_end`` override the Phase 8 date-dimension
    range (inclusive).  When omitted they come from ``AIS_DATE_DIM_START`` /
    ``AIS_DATE_DIM_END``, then from the defaults in ``settings.py``.
    """
    gap_threshold_minutes, max_plausible_speed_knots = _movement_thresholds(
        gap_threshold_minutes, max_plausible_speed_knots
    )
    (
        activity_stationary_max_knots,
        activity_slow_max_knots,
        activity_high_speed_min_knots,
    ) = _activity_thresholds(
        activity_stationary_max_knots,
        activity_slow_max_knots,
        activity_high_speed_min_knots,
    )
    (
        port_detection_radius_nm,
        min_port_dwell_minutes,
        port_area_radius_nm,
        destination_match_radius_nm,
    ) = _port_thresholds(
        port_detection_radius_nm,
        min_port_dwell_minutes,
        port_area_radius_nm,
        destination_match_radius_nm,
    )
    date_dim_start, date_dim_end = _date_thresholds(
        date_dim_start, date_dim_end
    )

    before: Dict[str, int] = {}
    after: Dict[str, int] = {}
    port_quality: Dict[str, Any] = {}
    maritime_area_quality: Dict[str, Any] = {}
    movement_quality: Dict[str, Any] = {}
    spatial_quality: Dict[str, Any] = {}
    activity_quality: Dict[str, Any] = {}
    port_proximity_quality: Dict[str, Any] = {}
    port_call_quality: Dict[str, Any] = {}
    date_dim_quality: Dict[str, Any] = {}
    daily_activity_quality: Dict[str, Any] = {}

    con.execute("BEGIN TRANSACTION")
    try:
        if full_refresh:
            log.warning("Full refresh requested: dropping Silver/Gold objects")
            con.execute(read_sql(RESET_SQL))

        con.execute(read_sql(SCHEMA_SQL))
        before = table_counts(con)

        # The reference dimensions are built even when Bronze is empty, so they
        # are available as soon as the reference tables are loaded.
        if table_exists(con, "silver_ports"):
            log.debug("Executing %s", PORT_DIM_SQL)
            con.execute(read_sql(PORT_DIM_SQL))
        port_quality = validate_dim_port(con)
        if port_quality["status"] == "FAIL":
            log.error("dim_port quality: %s | %s", port_quality["status"], port_quality["notes"])
        else:
            log.info("dim_port quality: %s | %s", port_quality["status"], port_quality["notes"])

        if table_exists(con, "silver_maritime_areas"):
            log.debug("Executing %s", MARITIME_AREA_DIM_SQL)
            con.execute(read_sql(MARITIME_AREA_DIM_SQL))
        maritime_area_quality = validate_dim_maritime_area(con)
        if maritime_area_quality["status"] == "FAIL":
            log.error(
                "dim_maritime_area quality: %s | %s",
                maritime_area_quality["status"],
                maritime_area_quality["notes"],
            )
        else:
            log.info(
                "dim_maritime_area quality: %s | %s",
                maritime_area_quality["status"],
                maritime_area_quality["notes"],
            )

        if not table_exists(con, "raw_ais_stream"):
            log.warning(
                "Bronze table 'raw_ais_stream' does not exist yet - "
                "schema created, nothing to load."
            )
            con.execute(
                "CREATE OR REPLACE TEMP TABLE _run AS "
                "SELECT ?::TIMESTAMP AS from_ts, ?::TIMESTAMP AS to_ts, "
                "?::DOUBLE AS gap_threshold_minutes, "
                "?::DOUBLE AS max_plausible_speed_knots, "
                "?::DOUBLE AS stationary_max_knots, "
                "?::DOUBLE AS slow_max_knots, "
                "?::DOUBLE AS high_speed_min_knots, "
                "?::DOUBLE AS port_radius_nm, "
                "?::DOUBLE AS min_port_dwell_minutes, "
                "?::DOUBLE AS port_area_radius_nm, "
                "?::DOUBLE AS destination_match_radius_nm, "
                "?::DATE AS date_start, ?::DATE AS date_end",
                [
                    EPOCH,
                    EPOCH,
                    gap_threshold_minutes,
                    max_plausible_speed_knots,
                    activity_stationary_max_knots,
                    activity_slow_max_knots,
                    activity_high_speed_min_knots,
                    port_detection_radius_nm,
                    min_port_dwell_minutes,
                    port_area_radius_nm,
                    destination_match_radius_nm,
                    date_dim_start,
                    date_dim_end,
                ],
            )

            date_dim_quality = _ensure_dim_date(
                con,
                date_dim_start=date_dim_start,
                date_dim_end=date_dim_end,
                log=log,
            )
            if date_dim_quality["status"] == "FAIL":
                log.error(
                    "dim_date quality: %s | %s",
                    date_dim_quality["status"],
                    date_dim_quality["notes"],
                )
            else:
                log.info(
                    "dim_date quality: %s | %s",
                    date_dim_quality["status"],
                    date_dim_quality["notes"],
                )

            movement_quality = _ensure_movement_metrics(
                con,
                before_fact_count=before.get("fact_position_reports", 0),
                scope_ready=False,
                gap_threshold_minutes=gap_threshold_minutes,
                max_plausible_speed_knots=max_plausible_speed_knots,
                log=log,
            )
            if movement_quality["status"] == "FAIL":
                log.error(
                    "position movement quality: %s | %s",
                    movement_quality["status"],
                    movement_quality["notes"],
                )
            else:
                log.info(
                    "position movement quality: %s | %s",
                    movement_quality["status"],
                    movement_quality["notes"],
                )

            spatial_quality = _ensure_maritime_area_enrichment(
                con,
                before_fact_count=before.get("fact_position_reports", 0),
                scope_ready=False,
                log=log,
            )
            if spatial_quality["status"] == "FAIL":
                log.error(
                    "position maritime area quality: %s | %s",
                    spatial_quality["status"],
                    spatial_quality["notes"],
                )
            else:
                log.info(
                    "position maritime area quality: %s | %s",
                    spatial_quality["status"],
                    spatial_quality["notes"],
                )

            activity_quality = _ensure_vessel_activity(
                con,
                before_fact_count=before.get("fact_position_reports", 0),
                scope_ready=False,
                stationary_max_knots=activity_stationary_max_knots,
                slow_max_knots=activity_slow_max_knots,
                high_speed_min_knots=activity_high_speed_min_knots,
                log=log,
            )
            if activity_quality["status"] == "FAIL":
                log.error(
                    "vessel activity quality: %s | %s",
                    activity_quality["status"],
                    activity_quality["notes"],
                )
            else:
                log.info(
                    "vessel activity quality: %s | %s",
                    activity_quality["status"],
                    activity_quality["notes"],
                )

            port_proximity_quality = _ensure_position_port(
                con,
                before_fact_count=before.get("fact_position_reports", 0),
                scope_ready=False,
                port_radius_nm=port_detection_radius_nm,
                log=log,
            )
            if port_proximity_quality["status"] == "FAIL":
                log.error(
                    "position port proximity quality: %s | %s",
                    port_proximity_quality["status"],
                    port_proximity_quality["notes"],
                )
            else:
                log.info(
                    "position port proximity quality: %s | %s",
                    port_proximity_quality["status"],
                    port_proximity_quality["notes"],
                )

            port_call_quality = _ensure_port_calls(
                con,
                before_fact_count=before.get("fact_position_reports", 0),
                scope_ready=False,
                port_radius_nm=port_detection_radius_nm,
                min_port_dwell_minutes=min_port_dwell_minutes,
                port_area_radius_nm=port_area_radius_nm,
                destination_match_radius_nm=destination_match_radius_nm,
                log=log,
            )
            if port_call_quality["status"] == "FAIL":
                log.error(
                    "port call quality: %s | %s",
                    port_call_quality["status"],
                    port_call_quality["notes"],
                )
            else:
                log.info(
                    "port call quality: %s | %s",
                    port_call_quality["status"],
                    port_call_quality["notes"],
                )

            daily_activity_quality = _ensure_daily_activity(
                con,
                before_fact_count=before.get("fact_position_reports", 0),
                scope_ready=False,
                stationary_max_knots=activity_stationary_max_knots,
                slow_max_knots=activity_slow_max_knots,
                high_speed_min_knots=activity_high_speed_min_knots,
                port_radius_nm=port_detection_radius_nm,
                min_port_dwell_minutes=min_port_dwell_minutes,
                port_area_radius_nm=port_area_radius_nm,
                destination_match_radius_nm=destination_match_radius_nm,
                date_dim_start=date_dim_start,
                date_dim_end=date_dim_end,
                log=log,
            )
            if daily_activity_quality["status"] == "FAIL":
                log.error(
                    "daily vessel activity quality: %s | %s",
                    daily_activity_quality["status"],
                    daily_activity_quality["notes"],
                )
            else:
                log.info(
                    "daily vessel activity quality: %s | %s",
                    daily_activity_quality["status"],
                    daily_activity_quality["notes"],
                )

            con.execute("DROP TABLE IF EXISTS _run")
            con.execute("COMMIT")
            return {
                "status": "no_bronze",
                "before": before,
                "after": {},
                "port_quality": port_quality,
                "maritime_area_quality": maritime_area_quality,
                "movement_quality": movement_quality,
                "spatial_quality": spatial_quality,
                "activity_quality": activity_quality,
                "port_proximity_quality": port_proximity_quality,
                "port_call_quality": port_call_quality,
                "date_dim_quality": date_dim_quality,
                "daily_activity_quality": daily_activity_quality,
            }

        from_ts, to_ts = _compute_window(con, full_refresh)

        log.info("Processing Bronze window [%s .. %s]", from_ts, to_ts)
        con.execute(
            "CREATE OR REPLACE TEMP TABLE _run AS "
            "SELECT ?::TIMESTAMP AS from_ts, ?::TIMESTAMP AS to_ts, "
            "?::DOUBLE AS gap_threshold_minutes, "
            "?::DOUBLE AS max_plausible_speed_knots, "
            "?::DOUBLE AS stationary_max_knots, "
            "?::DOUBLE AS slow_max_knots, "
            "?::DOUBLE AS high_speed_min_knots, "
            "?::DOUBLE AS port_radius_nm, "
            "?::DOUBLE AS min_port_dwell_minutes, "
            "?::DOUBLE AS port_area_radius_nm, "
            "?::DOUBLE AS destination_match_radius_nm, "
            "?::DATE AS date_start, ?::DATE AS date_end",
            [
                from_ts,
                to_ts,
                gap_threshold_minutes,
                max_plausible_speed_knots,
                activity_stationary_max_knots,
                activity_slow_max_knots,
                activity_high_speed_min_knots,
                port_detection_radius_nm,
                min_port_dwell_minutes,
                port_area_radius_nm,
                destination_match_radius_nm,
                date_dim_start,
                date_dim_end,
            ],
        )

        date_dim_quality = _ensure_dim_date(
            con,
            date_dim_start=date_dim_start,
            date_dim_end=date_dim_end,
            log=log,
        )
        if date_dim_quality["status"] == "FAIL":
            log.error(
                "dim_date quality: %s | %s",
                date_dim_quality["status"],
                date_dim_quality["notes"],
            )
        else:
            log.info(
                "dim_date quality: %s | %s",
                date_dim_quality["status"],
                date_dim_quality["notes"],
            )

        for script in LOAD_SQL:
            log.debug("Executing %s", script)
            con.execute(read_sql(script))

        movement_quality = _ensure_movement_metrics(
            con,
            before_fact_count=before.get("fact_position_reports", 0),
            scope_ready=True,
            gap_threshold_minutes=gap_threshold_minutes,
            max_plausible_speed_knots=max_plausible_speed_knots,
            log=log,
        )
        if movement_quality["status"] == "FAIL":
            log.error(
                "position movement quality: %s | %s",
                movement_quality["status"],
                movement_quality["notes"],
            )
        else:
            log.info(
                "position movement quality: %s | %s",
                movement_quality["status"],
                movement_quality["notes"],
            )

        spatial_quality = _ensure_maritime_area_enrichment(
            con,
            before_fact_count=before.get("fact_position_reports", 0),
            scope_ready=True,
            log=log,
        )
        if spatial_quality["status"] == "FAIL":
            log.error(
                "position maritime area quality: %s | %s",
                spatial_quality["status"],
                spatial_quality["notes"],
            )
        else:
            log.info(
                "position maritime area quality: %s | %s",
                spatial_quality["status"],
                spatial_quality["notes"],
            )

        activity_quality = _ensure_vessel_activity(
            con,
            before_fact_count=before.get("fact_position_reports", 0),
            scope_ready=True,
            stationary_max_knots=activity_stationary_max_knots,
            slow_max_knots=activity_slow_max_knots,
            high_speed_min_knots=activity_high_speed_min_knots,
            log=log,
        )
        if activity_quality["status"] == "FAIL":
            log.error(
                "vessel activity quality: %s | %s",
                activity_quality["status"],
                activity_quality["notes"],
            )
        else:
            log.info(
                "vessel activity quality: %s | %s",
                activity_quality["status"],
                activity_quality["notes"],
            )

        port_proximity_quality = _ensure_position_port(
            con,
            before_fact_count=before.get("fact_position_reports", 0),
            scope_ready=True,
            port_radius_nm=port_detection_radius_nm,
            log=log,
        )
        if port_proximity_quality["status"] == "FAIL":
            log.error(
                "position port proximity quality: %s | %s",
                port_proximity_quality["status"],
                port_proximity_quality["notes"],
            )
        else:
            log.info(
                "position port proximity quality: %s | %s",
                port_proximity_quality["status"],
                port_proximity_quality["notes"],
            )

        port_call_quality = _ensure_port_calls(
            con,
            before_fact_count=before.get("fact_position_reports", 0),
            scope_ready=True,
            port_radius_nm=port_detection_radius_nm,
            min_port_dwell_minutes=min_port_dwell_minutes,
            port_area_radius_nm=port_area_radius_nm,
            destination_match_radius_nm=destination_match_radius_nm,
            log=log,
        )
        if port_call_quality["status"] == "FAIL":
            log.error(
                "port call quality: %s | %s",
                port_call_quality["status"],
                port_call_quality["notes"],
            )
        else:
            log.info(
                "port call quality: %s | %s",
                port_call_quality["status"],
                port_call_quality["notes"],
            )

        daily_activity_quality = _ensure_daily_activity(
            con,
            before_fact_count=before.get("fact_position_reports", 0),
            scope_ready=True,
            stationary_max_knots=activity_stationary_max_knots,
            slow_max_knots=activity_slow_max_knots,
            high_speed_min_knots=activity_high_speed_min_knots,
            port_radius_nm=port_detection_radius_nm,
            min_port_dwell_minutes=min_port_dwell_minutes,
            port_area_radius_nm=port_area_radius_nm,
            destination_match_radius_nm=destination_match_radius_nm,
            date_dim_start=date_dim_start,
            date_dim_end=date_dim_end,
            log=log,
        )
        if daily_activity_quality["status"] == "FAIL":
            log.error(
                "daily vessel activity quality: %s | %s",
                daily_activity_quality["status"],
                daily_activity_quality["notes"],
            )
        else:
            log.info(
                "daily vessel activity quality: %s | %s",
                daily_activity_quality["status"],
                daily_activity_quality["notes"],
            )

        _store_watermark(con, to_ts)
        con.execute("DROP TABLE IF EXISTS _run")
        after = table_counts(con)
        con.execute("COMMIT")
    except BaseException:
        try:
            con.execute("ROLLBACK")
        except Exception:  # pragma: no cover - rollback best effort
            log.exception("Rollback failed")
        raise

    deltas = {name: after.get(name, 0) - before.get(name, 0) for name in after}
    return {
        "status": "ok",
        "from_ts": from_ts,
        "to_ts": to_ts,
        "before": before,
        "after": after,
        "deltas": deltas,
        "port_quality": port_quality,
        "maritime_area_quality": maritime_area_quality,
        "movement_quality": movement_quality,
        "spatial_quality": spatial_quality,
        "activity_quality": activity_quality,
        "port_proximity_quality": port_proximity_quality,
        "port_call_quality": port_call_quality,
        "date_dim_quality": date_dim_quality,
        "daily_activity_quality": daily_activity_quality,
    }


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #


def main(argv: Optional[Sequence[str]] = None) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(
        description="Bronze -> Silver -> Gold transformation runner."
    )
    parser.add_argument(
        "--db",
        default=os.environ.get("AIS_DB_PATH", settings.DEFAULT_DB_PATH),
        help="Path to the DuckDB database (default: %(default)s).",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Drop Silver/Gold objects and rebuild them from all of Bronze.",
    )
    parser.add_argument(
        "--publish",
        action="store_true",
        help="After the transform, publish the Gold tables to the serving artifact.",
    )
    parser.add_argument(
        "--serving-mode",
        default=os.environ.get("AIS_SERVING_MODE", publish.MODE_DUCKDB),
        choices=publish.VALID_MODES,
        help="Serving artifact format (default: %(default)s).",
    )
    parser.add_argument(
        "--serving-db",
        default=os.environ.get("AIS_SERVING_DB", settings.DEFAULT_SERVING_DB),
        help="Serving DuckDB file path (default: %(default)s).",
    )
    parser.add_argument(
        "--serving-parquet-dir",
        default=os.environ.get(
            "AIS_SERVING_PARQUET_DIR", settings.DEFAULT_SERVING_PARQUET_DIR
        ),
        help="Serving Parquet directory (default: %(default)s).",
    )
    parser.add_argument(
        "--quality-report",
        action="store_true",
        help=(
            "After the transform, run the Phase 9 warehouse data-quality "
            "audit and log it. Exits 1 when a FAIL-severity check has "
            "violations."
        ),
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("AIS_LOG_LEVEL", "INFO"),
        help="Logging level (default: %(default)s).",
    )
    args = parser.parse_args(argv)

    settings.setup_logging(args.log_level.upper())

    db_path = os.path.abspath(args.db)
    if not os.path.exists(db_path):
        LOG.error("Database not found: %s (run ingest.py --init-db first)", db_path)
        return 2

    try:
        con = duckdb.connect(db_path)
    except duckdb.IOException as exc:
        LOG.error(
            "Cannot open %s for writing: %s\n"
            "DuckDB permits one read-write process at a time. If ingest.py is "
            "running, stop it first or run the transform from inside the daemon.",
            db_path,
            exc,
        )
        return 3

    try:
        result = run_transform(con, full_refresh=args.full_refresh)

        if result["status"] == "no_bronze":
            LOG.info("No Bronze data yet; schema is ready.")
        else:
            LOG.info("Transform complete.")
            for name, delta in result["deltas"].items():
                LOG.info("  %-26s %+d (total %d)", name, delta, result["after"][name])

        if args.publish:
            publish.publish(
                con,
                args.serving_mode,
                duckdb_path=args.serving_db,
                parquet_dir=args.serving_parquet_dir,
            )

        if args.quality_report:
            import quality

            report = quality.run_checks(con)
            if report["status"] == quality.FAIL:
                LOG.error(
                    "Data quality audit: %s | %s",
                    report["status"],
                    report["notes"],
                )
            else:
                LOG.info(
                    "Data quality audit: %s | %s",
                    report["status"],
                    report["notes"],
                )
            for check in report["checks"]:
                if check["status"] in (quality.FAIL, quality.WARN):
                    LOG.warning(
                        "  %s %s: %s violation(s) - %s",
                        check["status"],
                        check["name"],
                        check["violations"],
                        check["description"],
                    )
            if report["status"] == quality.FAIL:
                return 1
    finally:
        con.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
