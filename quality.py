#!/usr/bin/env python3
"""Warehouse-wide data-quality audit (enrichment Phase 9).

The per-phase transform validators check each table as it is built. This module
adds the cross-cutting audit from the Phase 9 specification: referential
integrity, uniqueness, temporal integrity, geographic integrity and movement
integrity over the finished Gold star schema.

It is deliberately **read-only**: every check is a SELECT, so it can run against
the warehouse when no writer holds it, or against the read-only serving copy.

Usage::

    python quality.py --db data/maritime_serving.duckdb
    python quality.py --db data/maritime_prod.duckdb --json report.json

Exit code is 0 for PASS/WARN/SKIP and 1 when a FAIL-severity check has
violations.  ``WARN`` covers the movement anomalies Phase 4 intentionally keeps
and flags rather than deleting; ``FAIL`` means the warehouse is internally
inconsistent.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

import duckdb
from dotenv import load_dotenv

import settings

PASS = "PASS"
WARN = "WARN"
FAIL = "FAIL"
SKIP = "SKIP"

CATEGORY_REFERENTIAL = "referential_integrity"
CATEGORY_UNIQUENESS = "uniqueness"
CATEGORY_TEMPORAL = "temporal_integrity"
CATEGORY_GEOGRAPHIC = "geographic_integrity"
CATEGORY_MOVEMENT = "movement_integrity"

CATEGORIES = (
    CATEGORY_REFERENTIAL,
    CATEGORY_UNIQUENESS,
    CATEGORY_TEMPORAL,
    CATEGORY_GEOGRAPHIC,
    CATEGORY_MOVEMENT,
)

# The great-circle distance between two points on Earth can never exceed half
# the circumference (~10,800 nautical miles). A larger stored distance is a
# calculation/storage error, not a real movement.
MAX_GREAT_CIRCLE_NM = 10800.0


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


def _max_plausible_speed() -> float:
    """Resolve the movement ceiling from the environment, then settings."""
    raw = os.environ.get("AIS_MAX_PLAUSIBLE_SPEED_KNOTS")
    if raw:
        try:
            return float(raw)
        except ValueError:
            pass
    return float(settings.DEFAULT_AIS_MAX_PLAUSIBLE_SPEED_KNOTS)


def _check(
    name: str,
    category: str,
    severity: str,
    tables: Sequence[str],
    description: str,
    sql: str,
) -> Dict[str, Any]:
    return {
        "name": name,
        "category": category,
        "severity": severity,
        "tables": tuple(tables),
        "description": description,
        "sql": sql,
    }


def build_checks(
    max_plausible_speed_knots: Optional[float] = None,
) -> List[Dict[str, Any]]:
    """Return the Phase 9 check catalogue.

    Each SQL statement returns a single integer: the number of violating rows.
    A check whose required tables are absent is reported as SKIP, which lets the
    audit run against a partially initialised database.
    """
    speed = (
        float(max_plausible_speed_knots)
        if max_plausible_speed_knots is not None
        else _max_plausible_speed()
    )
    speed_literal = f"{speed:.6f}"
    checks: List[Dict[str, Any]] = []

    # ------------------------------------------------------------------ #
    # Referential integrity
    # ------------------------------------------------------------------ #
    checks.append(
        _check(
            "referential.fact_port_calls.port_key",
            CATEGORY_REFERENTIAL,
            FAIL,
            ("fact_port_calls", "dim_port"),
            "every port call has a port_key that exists in dim_port",
            """
            SELECT count(*)
            FROM fact_port_calls f
            LEFT JOIN dim_port d ON d.port_key = f.port_key
            WHERE f.port_key IS NULL OR d.port_key IS NULL
            """,
        )
    )
    checks.append(
        _check(
            "referential.fact_position_reports.maritime_area_key",
            CATEGORY_REFERENTIAL,
            FAIL,
            ("fact_position_reports", "dim_maritime_area"),
            "every non-NULL maritime_area_key exists in dim_maritime_area",
            """
            SELECT count(*)
            FROM fact_position_reports f
            LEFT JOIN dim_maritime_area d
              ON d.maritime_area_key = f.maritime_area_key
            WHERE f.maritime_area_key IS NOT NULL
              AND d.maritime_area_key IS NULL
            """,
        )
    )
    checks.append(
        _check(
            "referential.fact_position_reports.port_key",
            CATEGORY_REFERENTIAL,
            FAIL,
            ("fact_position_reports", "dim_port"),
            "every non-NULL position port_key exists in dim_port",
            """
            SELECT count(*)
            FROM fact_position_reports f
            LEFT JOIN dim_port d ON d.port_key = f.port_key
            WHERE f.port_key IS NOT NULL AND d.port_key IS NULL
            """,
        )
    )
    checks.append(
        _check(
            "referential.fact_daily_vessel_activity.date_key",
            CATEGORY_REFERENTIAL,
            FAIL,
            ("fact_daily_vessel_activity", "dim_date"),
            "every daily fact date_key exists in dim_date",
            """
            SELECT count(*)
            FROM fact_daily_vessel_activity f
            LEFT JOIN dim_date d ON d.date_key = f.date_key
            WHERE f.date_key IS NULL OR d.date_key IS NULL
            """,
        )
    )
    for table in (
        "fact_position_reports",
        "fact_voyage_updates",
        "fact_vessel_activity",
        "fact_port_calls",
        "fact_daily_vessel_activity",
    ):
        checks.append(
            _check(
                f"referential.{table}.mmsi",
                CATEGORY_REFERENTIAL,
                FAIL,
                (table, "dim_vessel"),
                f"every {table} row has an mmsi that exists in dim_vessel",
                f"""
                SELECT count(*)
                FROM {table} f
                LEFT JOIN dim_vessel d ON d.mmsi = f.mmsi
                WHERE f.mmsi IS NULL OR d.mmsi IS NULL
                """,
            )
        )

    # ------------------------------------------------------------------ #
    # Uniqueness
    # ------------------------------------------------------------------ #
    checks.append(
        _check(
            "uniqueness.dim_port.port_code",
            CATEGORY_UNIQUENESS,
            FAIL,
            ("dim_port",),
            "dim_port.port_code is unique",
            """
            SELECT count(*)
            FROM (
                SELECT port_code
                FROM dim_port
                WHERE port_code IS NOT NULL
                GROUP BY port_code
                HAVING count(*) > 1
            ) duplicates
            """,
        )
    )
    checks.append(
        _check(
            "uniqueness.dim_maritime_area.source_area_id",
            CATEGORY_UNIQUENESS,
            FAIL,
            ("dim_maritime_area",),
            "dim_maritime_area.source_area_id is unique",
            """
            SELECT count(*)
            FROM (
                SELECT source_area_id
                FROM dim_maritime_area
                WHERE source_area_id IS NOT NULL
                GROUP BY source_area_id
                HAVING count(*) > 1
            ) duplicates
            """,
        )
    )
    checks.append(
        _check(
            "uniqueness.fact_port_calls.port_call_key",
            CATEGORY_UNIQUENESS,
            FAIL,
            ("fact_port_calls",),
            "fact_port_calls.port_call_key is present and unique",
            """
            SELECT count(*)
            FROM (
                SELECT port_call_key
                FROM fact_port_calls
                GROUP BY port_call_key
                HAVING count(*) > 1 OR port_call_key IS NULL
            ) duplicates
            """,
        )
    )
    checks.append(
        _check(
            "uniqueness.dim_vessel.mmsi",
            CATEGORY_UNIQUENESS,
            FAIL,
            ("dim_vessel",),
            "dim_vessel.mmsi is present and unique",
            """
            SELECT count(*)
            FROM (
                SELECT mmsi
                FROM dim_vessel
                GROUP BY mmsi
                HAVING count(*) > 1 OR mmsi IS NULL
            ) duplicates
            """,
        )
    )
    checks.append(
        _check(
            "uniqueness.dim_date.date_key",
            CATEGORY_UNIQUENESS,
            FAIL,
            ("dim_date",),
            "dim_date.date_key is present and unique",
            """
            SELECT count(*)
            FROM (
                SELECT date_key
                FROM dim_date
                GROUP BY date_key
                HAVING count(*) > 1 OR date_key IS NULL
            ) duplicates
            """,
        )
    )
    checks.append(
        _check(
            "uniqueness.fact_daily_vessel_activity.grain",
            CATEGORY_UNIQUENESS,
            FAIL,
            ("fact_daily_vessel_activity",),
            "one daily row per (mmsi, date_key)",
            """
            SELECT count(*)
            FROM (
                SELECT mmsi, date_key
                FROM fact_daily_vessel_activity
                GROUP BY mmsi, date_key
                HAVING count(*) > 1 OR mmsi IS NULL OR date_key IS NULL
            ) duplicates
            """,
        )
    )

    # ------------------------------------------------------------------ #
    # Temporal integrity
    # ------------------------------------------------------------------ #
    checks.append(
        _check(
            "temporal.fact_port_calls.arrival_before_departure",
            CATEGORY_TEMPORAL,
            FAIL,
            ("fact_port_calls",),
            "every port call has arrival_timestamp < departure_timestamp",
            """
            SELECT count(*)
            FROM fact_port_calls
            WHERE arrival_timestamp IS NULL
               OR departure_timestamp IS NULL
               OR departure_timestamp <= arrival_timestamp
            """,
        )
    )
    checks.append(
        _check(
            "temporal.fact_position_reports.previous_before_timestamp",
            CATEGORY_TEMPORAL,
            FAIL,
            ("fact_position_reports",),
            "previous_timestamp_utc <= timestamp_utc",
            """
            SELECT count(*)
            FROM fact_position_reports
            WHERE previous_timestamp_utc IS NOT NULL
              AND timestamp_utc IS NOT NULL
              AND previous_timestamp_utc > timestamp_utc
            """,
        )
    )
    checks.append(
        _check(
            "temporal.fact_position_reports.non_negative_elapsed",
            CATEGORY_TEMPORAL,
            FAIL,
            ("fact_position_reports",),
            "elapsed_seconds is never negative",
            """
            SELECT count(*)
            FROM fact_position_reports
            WHERE elapsed_seconds < 0
            """,
        )
    )
    checks.append(
        _check(
            "temporal.fact_vessel_activity.end_after_start",
            CATEGORY_TEMPORAL,
            FAIL,
            ("fact_vessel_activity",),
            "every activity segment has start_timestamp <= end_timestamp",
            """
            SELECT count(*)
            FROM fact_vessel_activity
            WHERE activity_start_timestamp IS NULL
               OR activity_end_timestamp IS NULL
               OR activity_end_timestamp < activity_start_timestamp
            """,
        )
    )

    # ------------------------------------------------------------------ #
    # Geographic integrity
    # ------------------------------------------------------------------ #
    checks.append(
        _check(
            "geographic.fact_position_reports.coordinates",
            CATEGORY_GEOGRAPHIC,
            FAIL,
            ("fact_position_reports",),
            "position coordinates are within -90..90 latitude and -180..180 longitude",
            """
            SELECT count(*)
            FROM fact_position_reports
            WHERE (latitude IS NOT NULL AND (latitude < -90 OR latitude > 90))
               OR (longitude IS NOT NULL AND (longitude < -180 OR longitude > 180))
            """,
        )
    )
    checks.append(
        _check(
            "geographic.fact_port_calls.coordinates",
            CATEGORY_GEOGRAPHIC,
            FAIL,
            ("fact_port_calls",),
            "arrival and departure coordinates are within range",
            """
            SELECT count(*)
            FROM fact_port_calls
            WHERE (arrival_latitude IS NOT NULL
                   AND (arrival_latitude < -90 OR arrival_latitude > 90))
               OR (arrival_longitude IS NOT NULL
                   AND (arrival_longitude < -180 OR arrival_longitude > 180))
               OR (departure_latitude IS NOT NULL
                   AND (departure_latitude < -90 OR departure_latitude > 90))
               OR (departure_longitude IS NOT NULL
                   AND (departure_longitude < -180 OR departure_longitude > 180))
            """,
        )
    )
    checks.append(
        _check(
            "geographic.fact_vessel_activity.coordinates",
            CATEGORY_GEOGRAPHIC,
            FAIL,
            ("fact_vessel_activity",),
            "segment start and end coordinates are within range",
            """
            SELECT count(*)
            FROM fact_vessel_activity
            WHERE (start_latitude IS NOT NULL
                   AND (start_latitude < -90 OR start_latitude > 90))
               OR (start_longitude IS NOT NULL
                   AND (start_longitude < -180 OR start_longitude > 180))
               OR (end_latitude IS NOT NULL
                   AND (end_latitude < -90 OR end_latitude > 90))
               OR (end_longitude IS NOT NULL
                   AND (end_longitude < -180 OR end_longitude > 180))
            """,
        )
    )
    checks.append(
        _check(
            "geographic.dim_port.coordinates",
            CATEGORY_GEOGRAPHIC,
            FAIL,
            ("dim_port",),
            "port coordinates are within range",
            """
            SELECT count(*)
            FROM dim_port
            WHERE (latitude IS NOT NULL AND (latitude < -90 OR latitude > 90))
               OR (longitude IS NOT NULL AND (longitude < -180 OR longitude > 180))
            """,
        )
    )
    checks.append(
        _check(
            "geographic.dim_maritime_area.centroid",
            CATEGORY_GEOGRAPHIC,
            FAIL,
            ("dim_maritime_area",),
            "maritime-area centroids are within range",
            """
            SELECT count(*)
            FROM dim_maritime_area
            WHERE (centroid_lat IS NOT NULL
                   AND (centroid_lat < -90 OR centroid_lat > 90))
               OR (centroid_lon IS NOT NULL
                   AND (centroid_lon < -180 OR centroid_lon > 180))
            """,
        )
    )
    checks.append(
        _check(
            "geographic.dim_aid_to_navigation.coordinates",
            CATEGORY_GEOGRAPHIC,
            FAIL,
            ("dim_aid_to_navigation",),
            "AtoN coordinates are within range",
            """
            SELECT count(*)
            FROM dim_aid_to_navigation
            WHERE (latitude IS NOT NULL AND (latitude < -90 OR latitude > 90))
               OR (longitude IS NOT NULL AND (longitude < -180 OR longitude > 180))
            """,
        )
    )

    # ------------------------------------------------------------------ #
    # Movement integrity
    # ------------------------------------------------------------------ #
    checks.append(
        _check(
            "movement.fact_position_reports.impossible_speed",
            CATEGORY_MOVEMENT,
            WARN,
            ("fact_position_reports",),
            f"reported or calculated speed above {speed_literal} knots (flagged, not deleted)",
            f"""
            SELECT count(*)
            FROM fact_position_reports
            WHERE (calculated_speed_knots IS NOT NULL
                   AND calculated_speed_knots > {speed_literal})
               OR (speed_over_ground IS NOT NULL
                   AND speed_over_ground > {speed_literal})
            """,
        )
    )
    checks.append(
        _check(
            "movement.fact_position_reports.impossible_distance",
            CATEGORY_MOVEMENT,
            FAIL,
            ("fact_position_reports",),
            "distance_from_previous_nm is non-negative and no greater than half the Earth's circumference",
            f"""
            SELECT count(*)
            FROM fact_position_reports
            WHERE distance_from_previous_nm IS NOT NULL
              AND (
                    distance_from_previous_nm < 0
                 OR distance_from_previous_nm > {MAX_GREAT_CIRCLE_NM:.6f}
              )
            """,
        )
    )
    checks.append(
        _check(
            "movement.fact_position_reports.zero_time_jump",
            CATEGORY_MOVEMENT,
            WARN,
            ("fact_position_reports",),
            "zero elapsed time with a non-zero distance (flagged as an invalid movement)",
            """
            SELECT count(*)
            FROM fact_position_reports
            WHERE elapsed_seconds = 0
              AND COALESCE(distance_from_previous_nm, 0.0) > 0
            """,
        )
    )
    checks.append(
        _check(
            "movement.fact_position_reports.flagged_anomaly",
            CATEGORY_MOVEMENT,
            WARN,
            ("fact_position_reports",),
            "rows Phase 4 flagged as is_invalid_movement (kept and reported, not deleted)",
            """
            SELECT count(*)
            FROM fact_position_reports
            WHERE COALESCE(is_invalid_movement, FALSE)
            """,
        )
    )
    checks.append(
        _check(
            "movement.fact_position_reports.flag_consistency",
            CATEGORY_MOVEMENT,
            FAIL,
            ("fact_position_reports",),
            "is_invalid_movement agrees with its elapsed-time / distance / speed rule",
            f"""
            SELECT count(*)
            FROM fact_position_reports
            WHERE COALESCE(is_invalid_movement, FALSE) IS DISTINCT FROM (
                previous_timestamp_utc IS NOT NULL
                AND (
                       elapsed_seconds < 0
                    OR (elapsed_seconds = 0
                        AND COALESCE(distance_from_previous_nm, 0.0) > 0)
                    OR (calculated_speed_knots IS NOT NULL
                        AND calculated_speed_knots > {speed_literal})
                )
            )
            """,
        )
    )

    return checks


def _aggregate_status(statuses: Sequence[str]) -> str:
    if FAIL in statuses:
        return FAIL
    if WARN in statuses:
        return WARN
    if statuses and all(status == SKIP for status in statuses):
        return SKIP
    return PASS


def run_checks(
    con: duckdb.DuckDBPyConnection,
    *,
    max_plausible_speed_knots: Optional[float] = None,
) -> Dict[str, Any]:
    """Run the Phase 9 audit and return a structured report.

    The connection may be read-only.  Missing tables produce SKIP checks rather
    than errors, so the audit is safe on a partially built warehouse.
    """
    specs = build_checks(max_plausible_speed_knots)
    results: List[Dict[str, Any]] = []
    for spec in specs:
        missing = [t for t in spec["tables"] if not _table_exists(con, t)]
        if missing:
            results.append(
                {
                    "name": spec["name"],
                    "category": spec["category"],
                    "severity": spec["severity"],
                    "description": spec["description"],
                    "violations": None,
                    "status": SKIP,
                    "missing_tables": missing,
                }
            )
            continue

        violations = int(con.execute(spec["sql"]).fetchone()[0])
        if violations == 0:
            status = PASS
        elif spec["severity"] == FAIL:
            status = FAIL
        else:
            status = WARN
        results.append(
            {
                "name": spec["name"],
                "category": spec["category"],
                "severity": spec["severity"],
                "description": spec["description"],
                "violations": violations,
                "status": status,
                "missing_tables": [],
            }
        )

    category_status: Dict[str, str] = {}
    for category in CATEGORIES:
        category_status[category] = _aggregate_status(
            [r["status"] for r in results if r["category"] == category]
        )

    statuses = [r["status"] for r in results]
    overall = _aggregate_status(statuses)
    failed = sum(1 for r in results if r["status"] == FAIL)
    warned = sum(1 for r in results if r["status"] == WARN)
    skipped = sum(1 for r in results if r["status"] == SKIP)
    violations = sum(
        int(r["violations"]) for r in results if r["violations"] is not None
    )

    report: Dict[str, Any] = {
        "status": overall,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "max_plausible_speed_knots": (
            float(max_plausible_speed_knots)
            if max_plausible_speed_knots is not None
            else _max_plausible_speed()
        ),
        "checks": results,
        "categories": category_status,
        "summary": {
            "checks": len(results),
            "passed": sum(1 for r in results if r["status"] == PASS),
            "failed": failed,
            "warned": warned,
            "skipped": skipped,
            "violations": violations,
        },
    }
    report["notes"] = (
        f"checks={len(results)}; passed={report['summary']['passed']}; "
        f"failed={failed}; warned={warned}; skipped={skipped}; "
        f"violations={violations}"
    )
    return report


def format_report(report: Dict[str, Any]) -> str:
    """Render a compact, human-readable audit report."""
    lines = [f"Data quality audit: {report['status']} | {report['notes']}"]
    for category in CATEGORIES:
        category_checks = [
            c for c in report["checks"] if c["category"] == category
        ]
        lines.append(
            f"  {category:24s} {report['categories'][category]:5s} "
            f"({len(category_checks)} checks)"
        )
    for check in report["checks"]:
        if check["status"] in (FAIL, WARN):
            lines.append(
                f"  {check['status']:5s} {check['name']}: "
                f"{check['violations']} violation(s) - {check['description']}"
            )
        elif check["status"] == SKIP:
            lines.append(
                f"  SKIP  {check['name']}: missing "
                f"{', '.join(check['missing_tables'])}"
            )
    return "\n".join(lines)


def main(argv: Optional[Sequence[str]] = None) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(
        description="Run the Phase 9 warehouse data-quality audit."
    )
    parser.add_argument(
        "--db",
        default=os.environ.get("AIS_DB_PATH", settings.DEFAULT_DB_PATH),
        help="Path to the DuckDB database (default: %(default)s).",
    )
    parser.add_argument(
        "--json",
        default=None,
        help="Optional path to write the full report as JSON.",
    )
    parser.add_argument(
        "--max-plausible-speed-knots",
        type=float,
        default=None,
        help=(
            "Movement speed ceiling used by the flag-consistency check "
            "(default: AIS_MAX_PLAUSIBLE_SPEED_KNOTS or settings)."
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
        print(f"Database not found: {db_path}")
        return 2

    try:
        con = duckdb.connect(db_path, read_only=True)
    except duckdb.IOException as exc:
        print(f"Cannot open {db_path} read-only: {exc}")
        return 3

    try:
        report = run_checks(
            con,
            max_plausible_speed_knots=args.max_plausible_speed_knots,
        )
    finally:
        con.close()

    print(format_report(report))

    if args.json:
        with open(args.json, "w", encoding="utf-8") as hand:
            json.dump(report, hand, indent=2)
        print(f"Report written to {os.path.abspath(args.json)}")

    return 1 if report["status"] == FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
