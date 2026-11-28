#!/usr/bin/env python3
"""Analytical validation for the enriched maritime warehouse (Phase 10).

Phase 10 of the enrichment specification asks whether the finished star schema
actually answers useful analytical questions about vessel movement, maritime
traffic, ports, voyages and data quality.  This module runs one named,
read-only query per question and prints a compact report.

It adds no tables and changes no pipeline behaviour.  Like ``quality.py`` it is
read-only, so it can target the warehouse when no writer holds it or the
read-only serving copy.  A query whose required tables are absent is reported
as ``SKIP`` rather than raising.

Usage::

    python analytics.py --db data/maritime_serving.duckdb
    python analytics.py --db data/maritime_prod.duckdb --json report.json
    python analytics.py --section ports --section voyages --limit 20

Exit code is 0 for PASS/PARTIAL/SKIP.  ``PASS`` means every query ran;
``PARTIAL`` means some tables were missing; ``SKIP`` means nothing could run.
Empty results are valid (for example, no vessel has two port calls yet) and are
reported as ``EMPTY`` without affecting the overall status.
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
PARTIAL = "PARTIAL"
SKIP = "SKIP"

STATUS_OK = "OK"
STATUS_EMPTY = "EMPTY"
STATUS_SKIP = "SKIP"

SECTION_VESSEL_MOVEMENT = "vessel_movement"
SECTION_MARITIME_TRAFFIC = "maritime_traffic"
SECTION_PORTS = "ports"
SECTION_VOYAGES = "voyages"
SECTION_DATA_QUALITY = "data_quality"

SECTION_TITLES = {
    SECTION_VESSEL_MOVEMENT: "Vessel movement",
    SECTION_MARITIME_TRAFFIC: "Maritime traffic",
    SECTION_PORTS: "Ports",
    SECTION_VOYAGES: "Voyages",
    SECTION_DATA_QUALITY: "Data quality",
}

SECTION_ORDER = (
    SECTION_VESSEL_MOVEMENT,
    SECTION_MARITIME_TRAFFIC,
    SECTION_PORTS,
    SECTION_VOYAGES,
    SECTION_DATA_QUALITY,
)

# "Reported and calculated speeds differ significantly" needs a threshold.
# Five knots is deliberately loose: AIS speed reports are noisy, so this only
# counts material disagreements between the reported SOG and the speed derived
# from the great-circle distance and elapsed time.
DEFAULT_SPEED_DIFFERENCE_KNOTS = 5.0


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


def _query(
    name: str,
    section: str,
    title: str,
    tables: Sequence[str],
    sql: str,
) -> Dict[str, Any]:
    return {
        "name": name,
        "section": section,
        "title": title,
        "tables": tuple(tables),
        "sql": sql,
    }


def build_queries(
    speed_difference_knots: float = DEFAULT_SPEED_DIFFERENCE_KNOTS,
) -> List[Dict[str, Any]]:
    """Return the Phase 10 analytical validation catalogue."""
    threshold = f"{float(speed_difference_knots):.6f}"
    queries: List[Dict[str, Any]] = []

    # ------------------------------------------------------------------ #
    # Vessel movement
    # ------------------------------------------------------------------ #
    queries.append(
        _query(
            "vessel_distance",
            SECTION_VESSEL_MOVEMENT,
            "How far did each vessel travel?",
            ("fact_position_reports", "dim_vessel"),
            """
            SELECT
                v.mmsi,
                v.vessel_name,
                round(
                    COALESCE(sum(f.distance_from_previous_nm), 0), 2
                ) AS distance_nm,
                count(f.report_id) AS positions
            FROM dim_vessel v
            LEFT JOIN fact_position_reports f USING (mmsi)
            GROUP BY v.mmsi, v.vessel_name
            HAVING count(f.report_id) > 0
            ORDER BY distance_nm DESC
            """,
        )
    )
    queries.append(
        _query(
            "vessel_activity",
            SECTION_VESSEL_MOVEMENT,
            "Which vessels were most active?",
            ("fact_daily_vessel_activity", "dim_vessel"),
            """
            SELECT
                v.mmsi,
                v.vessel_name,
                round(sum(
                    COALESCE(a.moving_minutes, 0)
                  + COALESCE(a.slow_movement_minutes, 0)
                  + COALESCE(a.high_speed_minutes, 0)
                ), 1) AS moving_minutes,
                sum(a.position_count) AS positions
            FROM fact_daily_vessel_activity a
            JOIN dim_vessel v USING (mmsi)
            GROUP BY v.mmsi, v.vessel_name
            ORDER BY moving_minutes DESC NULLS LAST
            """,
        )
    )
    queries.append(
        _query(
            "vessel_stationary",
            SECTION_VESSEL_MOVEMENT,
            "Which vessels were stationary for the longest time?",
            ("fact_daily_vessel_activity", "dim_vessel"),
            """
            SELECT
                v.mmsi,
                v.vessel_name,
                round(sum(COALESCE(a.stationary_minutes, 0)), 1)
                    AS stationary_minutes,
                sum(a.position_count) AS positions
            FROM fact_daily_vessel_activity a
            JOIN dim_vessel v USING (mmsi)
            GROUP BY v.mmsi, v.vessel_name
            ORDER BY stationary_minutes DESC NULLS LAST
            """,
        )
    )
    queries.append(
        _query(
            "vessel_gaps",
            SECTION_VESSEL_MOVEMENT,
            "Which vessels had the most AIS gaps?",
            ("fact_vessel_activity", "dim_vessel"),
            """
            SELECT
                v.mmsi,
                v.vessel_name,
                count(*) AS gap_segments,
                round(sum(COALESCE(g.duration_minutes, 0)), 1)
                    AS gap_minutes
            FROM fact_vessel_activity g
            JOIN dim_vessel v USING (mmsi)
            WHERE g.activity_state = 'SIGNAL_GAP'
            GROUP BY v.mmsi, v.vessel_name
            ORDER BY gap_minutes DESC NULLS LAST
            """,
        )
    )

    # ------------------------------------------------------------------ #
    # Maritime traffic
    # ------------------------------------------------------------------ #
    queries.append(
        _query(
            "area_observations",
            SECTION_MARITIME_TRAFFIC,
            "Which maritime areas had the most observations?",
            ("fact_position_reports", "dim_maritime_area"),
            """
            SELECT
                d.maritime_area_key,
                d.area_name,
                d.pol_type,
                count(*) AS observations,
                count(DISTINCT f.mmsi) AS vessels
            FROM fact_position_reports f
            JOIN dim_maritime_area d USING (maritime_area_key)
            GROUP BY d.maritime_area_key, d.area_name, d.pol_type
            ORDER BY observations DESC
            """,
        )
    )
    queries.append(
        _query(
            "area_vessels",
            SECTION_MARITIME_TRAFFIC,
            "Which maritime areas had the most unique vessels?",
            ("fact_position_reports", "dim_maritime_area"),
            """
            SELECT
                d.maritime_area_key,
                d.area_name,
                count(DISTINCT f.mmsi) AS vessels,
                count(*) AS observations
            FROM fact_position_reports f
            JOIN dim_maritime_area d USING (maritime_area_key)
            GROUP BY d.maritime_area_key, d.area_name
            ORDER BY vessels DESC, observations DESC
            """,
        )
    )
    queries.append(
        _query(
            "traffic_by_day",
            SECTION_MARITIME_TRAFFIC,
            "How does traffic vary by day?",
            ("fact_position_reports", "dim_date"),
            """
            SELECT
                d.date,
                d.day_name,
                d.is_weekend,
                count(*) AS observations,
                count(DISTINCT f.mmsi) AS vessels,
                round(avg(f.speed_over_ground), 2) AS average_speed_knots
            FROM fact_position_reports f
            JOIN dim_date d ON d.date = CAST(f.timestamp_utc AS DATE)
            GROUP BY d.date, d.day_name, d.is_weekend
            ORDER BY d.date
            """,
        )
    )

    # ------------------------------------------------------------------ #
    # Ports
    # ------------------------------------------------------------------ #
    queries.append(
        _query(
            "port_visits",
            SECTION_PORTS,
            "Which ports received the most inferred vessel visits?",
            ("fact_port_calls", "dim_port"),
            """
            SELECT
                p.port_key,
                p.port_code,
                p.port_name,
                p.country_code,
                count(*) AS visits,
                count(DISTINCT c.mmsi) AS vessels,
                round(avg(c.duration_minutes), 1) AS average_dwell_minutes
            FROM fact_port_calls c
            JOIN dim_port p USING (port_key)
            GROUP BY p.port_key, p.port_code, p.port_name, p.country_code
            ORDER BY visits DESC, average_dwell_minutes DESC NULLS LAST
            """,
        )
    )
    queries.append(
        _query(
            "port_visitors",
            SECTION_PORTS,
            "Which vessels visited a specific port?",
            ("fact_port_calls", "dim_port", "dim_vessel"),
            """
            SELECT
                p.port_code,
                p.port_name,
                v.vessel_name,
                c.mmsi,
                c.arrival_timestamp,
                c.departure_timestamp,
                round(c.duration_minutes, 1) AS dwell_minutes,
                c.destination_match_status
            FROM fact_port_calls c
            JOIN dim_port p USING (port_key)
            JOIN dim_vessel v USING (mmsi)
            ORDER BY c.arrival_timestamp DESC
            """,
        )
    )
    queries.append(
        _query(
            "port_dwell",
            SECTION_PORTS,
            "What was the average dwell time?",
            ("fact_port_calls", "dim_port"),
            """
            SELECT
                p.port_code,
                p.port_name,
                count(*) AS calls,
                round(avg(c.duration_minutes), 1) AS average_dwell_minutes,
                round(min(c.duration_minutes), 1) AS minimum_dwell_minutes,
                round(max(c.duration_minutes), 1) AS maximum_dwell_minutes
            FROM fact_port_calls c
            JOIN dim_port p USING (port_key)
            GROUP BY p.port_code, p.port_name
            ORDER BY calls DESC, average_dwell_minutes DESC NULLS LAST
            """,
        )
    )
    queries.append(
        _query(
            "repeat_visits",
            SECTION_PORTS,
            "Which vessels repeatedly visited the same ports?",
            ("fact_port_calls", "dim_vessel", "dim_port"),
            """
            SELECT
                v.mmsi,
                v.vessel_name,
                p.port_code,
                p.port_name,
                count(*) AS visits
            FROM fact_port_calls c
            JOIN dim_vessel v USING (mmsi)
            JOIN dim_port p USING (port_key)
            GROUP BY v.mmsi, v.vessel_name, p.port_code, p.port_name
            HAVING count(*) > 1
            ORDER BY visits DESC, v.vessel_name
            """,
        )
    )

    # ------------------------------------------------------------------ #
    # Voyages
    # ------------------------------------------------------------------ #
    queries.append(
        _query(
            "reported_destinations",
            SECTION_VOYAGES,
            "What was the reported destination?",
            ("dim_vessel",),
            """
            SELECT
                mmsi,
                vessel_name,
                destination,
                eta_resolved_at,
                voyage_updated_at
            FROM dim_vessel
            WHERE destination IS NOT NULL AND trim(destination) <> ''
            ORDER BY voyage_updated_at DESC NULLS LAST, vessel_name
            """,
        )
    )
    queries.append(
        _query(
            "destination_presence",
            SECTION_VOYAGES,
            "Did the vessel actually appear near that destination?",
            ("dim_vessel", "fact_port_calls"),
            """
            SELECT
                v.mmsi,
                v.vessel_name,
                v.destination AS reported_destination,
                count(c.port_call_key) AS port_calls,
                count(*) FILTER (
                    WHERE c.destination_match_status = 'MATCHED'
                ) AS matched_calls,
                count(*) FILTER (
                    WHERE c.destination_match_status = 'MATCHED'
                ) > 0 AS appeared_near_destination
            FROM dim_vessel v
            LEFT JOIN fact_port_calls c USING (mmsi)
            WHERE v.destination IS NOT NULL AND trim(v.destination) <> ''
            GROUP BY v.mmsi, v.vessel_name, v.destination
            ORDER BY appeared_near_destination DESC, matched_calls DESC,
                     v.vessel_name
            """,
        )
    )
    queries.append(
        _query(
            "port_call_intervals",
            SECTION_VOYAGES,
            "How long did it take between inferred port calls?",
            ("fact_port_calls", "dim_port", "dim_vessel"),
            """
            WITH calls AS (
                SELECT
                    c.mmsi,
                    c.arrival_timestamp,
                    c.departure_timestamp,
                    p.port_code,
                    lag(p.port_code) OVER (
                        PARTITION BY c.mmsi ORDER BY c.arrival_timestamp
                    ) AS previous_port_code,
                    lag(c.departure_timestamp) OVER (
                        PARTITION BY c.mmsi ORDER BY c.arrival_timestamp
                    ) AS previous_departure_timestamp
                FROM fact_port_calls c
                JOIN dim_port p USING (port_key)
            )
            SELECT
                v.mmsi,
                v.vessel_name,
                c.previous_port_code,
                c.port_code,
                c.previous_departure_timestamp,
                c.arrival_timestamp,
                round(
                    date_diff(
                        'second',
                        c.previous_departure_timestamp,
                        c.arrival_timestamp
                    ) / 3600.0,
                    2
                ) AS hours_between_calls
            FROM calls c
            JOIN dim_vessel v USING (mmsi)
            WHERE c.previous_departure_timestamp IS NOT NULL
            ORDER BY hours_between_calls
            """,
        )
    )

    # ------------------------------------------------------------------ #
    # Data quality
    # ------------------------------------------------------------------ #
    queries.append(
        _query(
            "destination_match",
            SECTION_DATA_QUALITY,
            "How many AIS destinations matched known ports?",
            ("fact_port_calls",),
            """
            SELECT
                destination_match_status,
                count(*) AS calls,
                count(DISTINCT mmsi) AS vessels
            FROM fact_port_calls
            GROUP BY destination_match_status
            ORDER BY calls DESC
            """,
        )
    )
    queries.append(
        _query(
            "area_coverage",
            SECTION_DATA_QUALITY,
            "What percentage of positions could be mapped to a maritime area?",
            ("fact_position_reports",),
            """
            SELECT
                count(*) AS positions,
                count(*) FILTER (
                    WHERE maritime_area_key IS NOT NULL
                ) AS mapped_positions,
                round(
                    100.0 * count(*) FILTER (
                        WHERE maritime_area_key IS NOT NULL
                    ) / nullif(count(*), 0),
                    2
                ) AS mapped_percentage
            FROM fact_position_reports
            """,
        )
    )
    queries.append(
        _query(
            "speed_difference",
            SECTION_DATA_QUALITY,
            "How frequently do reported and calculated speeds differ significantly?",
            ("fact_position_reports",),
            f"""
            SELECT
                count(*) AS positions,
                count(*) FILTER (
                    WHERE speed_difference_knots IS NOT NULL
                ) AS comparable_positions,
                count(*) FILTER (
                    WHERE abs(speed_difference_knots) > {threshold}
                ) AS significant_differences,
                round(
                    100.0 * count(*) FILTER (
                        WHERE abs(speed_difference_knots) > {threshold}
                    ) / nullif(count(*) FILTER (
                        WHERE speed_difference_knots IS NOT NULL
                    ), 0),
                    2
                ) AS significant_percentage,
                round(avg(abs(speed_difference_knots)), 2)
                    AS mean_absolute_difference_knots,
                round(max(abs(speed_difference_knots)), 2)
                    AS maximum_absolute_difference_knots
            FROM fact_position_reports
            """,
        )
    )

    return queries


def run_analytics(
    con: duckdb.DuckDBPyConnection,
    *,
    limit: int = 10,
    speed_difference_knots: float = DEFAULT_SPEED_DIFFERENCE_KNOTS,
    sections: Optional[Sequence[str]] = None,
) -> Dict[str, Any]:
    """Run the analytical validation and return a structured report.

    ``limit`` only controls how many rows are printed; every query is fully
    evaluated so the report can state the true row count.  The connection may
    be read-only.
    """
    selected = (
        tuple(dict.fromkeys(sections)) if sections else SECTION_ORDER
    )
    unknown = [s for s in selected if s not in SECTION_ORDER]
    if unknown:
        raise ValueError(f"unknown section(s): {', '.join(unknown)}")

    catalogue = [
        q
        for q in build_queries(speed_difference_knots)
        if q["section"] in selected
    ]

    results: List[Dict[str, Any]] = []
    for spec in catalogue:
        missing = [t for t in spec["tables"] if not _table_exists(con, t)]
        if missing:
            results.append(
                {
                    "name": spec["name"],
                    "section": spec["section"],
                    "title": spec["title"],
                    "status": STATUS_SKIP,
                    "columns": [],
                    "rows": [],
                    "row_count": 0,
                    "missing_tables": missing,
                }
            )
            continue

        cursor = con.execute(spec["sql"])
        columns = [d[0] for d in cursor.description]
        rows = [list(row) for row in cursor.fetchall()]
        results.append(
            {
                "name": spec["name"],
                "section": spec["section"],
                "title": spec["title"],
                "status": STATUS_OK if rows else STATUS_EMPTY,
                "columns": columns,
                "rows": rows,
                "row_count": len(rows),
                "missing_tables": [],
            }
        )

    sections_report: Dict[str, List[Dict[str, Any]]] = {}
    for section in selected:
        sections_report[section] = [
            r for r in results if r["section"] == section
        ]

    skipped = sum(1 for r in results if r["status"] == STATUS_SKIP)
    empty = sum(1 for r in results if r["status"] == STATUS_EMPTY)
    ran = len(results) - skipped
    if skipped == 0:
        overall = PASS
    elif ran == 0:
        overall = SKIP
    else:
        overall = PARTIAL

    report: Dict[str, Any] = {
        "status": overall,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "speed_difference_knots": float(speed_difference_knots),
        "limit": int(limit),
        "sections": sections_report,
        "summary": {
            "sections": len(selected),
            "queries": len(results),
            "ran": ran,
            "empty": empty,
            "skipped": skipped,
            "rows": sum(r["row_count"] for r in results),
        },
    }
    report["notes"] = (
        f"sections={len(selected)}; queries={len(results)}; ran={ran}; "
        f"empty={empty}; skipped={skipped}; "
        f"rows={report['summary']['rows']}"
    )
    return report


def _format_value(value: Any) -> str:
    if value is None:
        return "-"
    return str(value)


def format_report(report: Dict[str, Any], limit: Optional[int] = None) -> str:
    """Render a compact, human-readable analytical report."""
    shown = int(limit if limit is not None else report.get("limit", 10))
    lines = [f"Analytical validation: {report['status']} | {report['notes']}"]

    for section, queries in report["sections"].items():
        lines.append("")
        lines.append(f"== {SECTION_TITLES.get(section, section)} ==")
        for result in queries:
            if result["status"] == STATUS_SKIP:
                lines.append(
                    f"-- {result['title']} [SKIP: missing "
                    f"{', '.join(result['missing_tables'])}]"
                )
                continue
            if result["status"] == STATUS_EMPTY:
                lines.append(f"-- {result['title']} [EMPTY]")
                continue

            total = result["row_count"]
            header = (
                f"-- {result['title']} ({total} row"
                f"{'' if total == 1 else 's'}"
                f"{'' if total <= shown else f', showing {shown}'})"
            )
            lines.append(header)
            lines.append("   " + " | ".join(result["columns"]))
            for row in result["rows"][:shown]:
                lines.append(
                    "   " + " | ".join(_format_value(v) for v in row)
                )
    return "\n".join(lines)


def main(argv: Optional[Sequence[str]] = None) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(
        description="Run the Phase 10 analytical validation."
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
        "--section",
        action="append",
        choices=SECTION_ORDER,
        help=(
            "Run only this section (repeatable). Default: all sections. "
            f"Choices: {', '.join(SECTION_ORDER)}."
        ),
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=10,
        help="Maximum rows printed per query (default: %(default)s).",
    )
    parser.add_argument(
        "--speed-difference-knots",
        type=float,
        default=DEFAULT_SPEED_DIFFERENCE_KNOTS,
        help=(
            "Absolute reported-vs-calculated speed difference treated as "
            "significant (default: %(default)s)."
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
        report = run_analytics(
            con,
            limit=args.limit,
            speed_difference_knots=args.speed_difference_knots,
            sections=args.section,
        )
    finally:
        con.close()

    print(format_report(report))

    if args.json:
        with open(args.json, "w", encoding="utf-8") as hand:
            json.dump(report, hand, indent=2, default=str)
        print(f"Report written to {os.path.abspath(args.json)}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
