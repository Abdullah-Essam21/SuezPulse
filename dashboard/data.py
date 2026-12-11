"""Read-only data access for the Streamlit dashboard.

Every query opens its own short-lived read-only DuckDB connection and closes it
before returning.  The serving file is replaced by the pipeline, so no
connection is shared or cached.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import streamlit as st
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "maritime_serving.duckdb"
CACHE_TTL_SECONDS = 30

GOLD_TABLES = [
    "dim_vessel",
    "dim_port",
    "dim_maritime_area",
    "dim_date",
    "fact_position_reports",
    "fact_voyage_updates",
    "fact_vessel_activity",
    "fact_daily_vessel_activity",
    "fact_port_calls",
]


@dataclass(frozen=True)
class QueryError:
    """A friendly error returned by the query layer."""

    message: str
    detail: str = ""


@dataclass
class OverviewData:
    """Everything the Overview page needs for one filter combination."""

    kpis: dict[str, Any]
    positions_per_hour: pd.DataFrame
    positions_per_day: pd.DataFrame
    active_vessels_per_hour: pd.DataFrame
    active_vessels_per_day: pd.DataFrame
    transponder_counts: pd.DataFrame
    area_counts: pd.DataFrame
    latest_positions: pd.DataFrame
    port_calls_per_hour: pd.DataFrame
    port_calls_per_day: pd.DataFrame


@dataclass
class MovementData:
    """Everything the Vessel movement page needs for one filter combination."""

    kpis: dict[str, Any]
    quality: dict[str, Any]
    positions: pd.DataFrame
    activity_segments: pd.DataFrame
    fleet_speeds: pd.DataFrame
    fleet_speed_pairs: pd.DataFrame
    fleet_activity: pd.DataFrame


@dataclass
class PortFilterOptions:
    """Choices for the Ports and calls local filters."""

    countries: list[str]
    ports: list[dict[str, Any]]
    confidence_levels: list[str]


@dataclass
class PortCallData:
    """Everything the Ports and calls page needs for one filter combination."""

    kpis: dict[str, Any]
    ports_map: pd.DataFrame
    top_ports_by_calls: pd.DataFrame
    top_ports_by_dwell: pd.DataFrame
    calls_per_hour: pd.DataFrame
    calls_per_day: pd.DataFrame
    confidence_counts: pd.DataFrame
    match_counts: pd.DataFrame
    calls: pd.DataFrame
    repeat_visits: pd.DataFrame


@dataclass
class FleetCompositionData:
    """Vessel type and length breakdown for the Overview page."""

    vessel_types: pd.DataFrame
    vessel_lengths: pd.DataFrame


@dataclass
class DailyTrendsData:
    """Everything the Daily trends page needs for one filter combination."""

    kpis: dict[str, Any]
    active_vessels_per_hour: pd.DataFrame
    active_vessels_per_day: pd.DataFrame
    distance_per_hour: pd.DataFrame
    distance_per_day: pd.DataFrame
    activity_minutes_per_hour: pd.DataFrame
    activity_minutes_per_day: pd.DataFrame
    port_calls_per_hour: pd.DataFrame
    port_calls_per_day: pd.DataFrame
    signal_gap_per_hour: pd.DataFrame
    signal_gap_per_day: pd.DataFrame
    top_vessels_by_distance: pd.DataFrame


@dataclass
class CoverageData:
    """Coverage checks and transponder comparison for the full serving copy."""

    coverage: pd.DataFrame
    transponder_comparison: pd.DataFrame


def db_path() -> Path:
    """Return the serving database path from the environment."""
    configured = os.getenv("DASHBOARD_DB_PATH")
    if not configured:
        return DEFAULT_DB_PATH
    path = Path(configured).expanduser()
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path


def _catalog_message(exc: Exception) -> str:
    match = re.search(
        r"Table with name ([A-Za-z0-9_]+) does not exist",
        str(exc),
        flags=re.IGNORECASE,
    )
    if match:
        return f"Table {match.group(1)} is not available in the serving copy."
    return "A required table is not available in the serving copy."


def query_df(
    sql: str,
    params: list[Any] | None = None,
) -> pd.DataFrame | QueryError:
    """Run one read-only query and return a DataFrame or a friendly error."""
    path = db_path()
    if not path.is_file():
        return QueryError(
            "Serving database not found. Start the pipeline or check "
            "DASHBOARD_DB_PATH.",
            str(path),
        )

    con: duckdb.DuckDBPyConnection | None = None
    try:
        con = duckdb.connect(str(path), read_only=True)
        return con.execute(sql, params or []).df()
    except duckdb.CatalogException as exc:
        return QueryError(_catalog_message(exc), str(exc))
    except duckdb.ConnectionException as exc:
        return QueryError(
            "The serving database is being updated. Try again in a moment.",
            str(exc),
        )
    except duckdb.IOException as exc:
        return QueryError(
            "The serving database is being updated. Try again in a moment.",
            str(exc),
        )
    except duckdb.Error as exc:
        return QueryError("Could not read the serving database.", str(exc))
    finally:
        if con is not None:
            con.close()


def _vessel_search_clause(column: str, vessel_search: str) -> tuple[str, list[Any]]:
    term = vessel_search.strip()
    if not term:
        return "", []
    clause = (
        f"{column} IN (SELECT mmsi FROM dim_vessel "
        "WHERE vessel_name ILIKE ? OR mmsi ILIKE ?)"
    )
    pattern = f"%{term}%"
    return clause, [pattern, pattern]


def _position_where(
    start_date: date,
    end_date: date,
    vessel_search: str,
) -> tuple[str, list[Any]]:
    clauses = [
        "p.timestamp_utc >= ?",
        "p.timestamp_utc < ? + INTERVAL '1 day'",
    ]
    params: list[Any] = [start_date, end_date]
    vessel_clause, vessel_params = _vessel_search_clause("p.mmsi", vessel_search)
    if vessel_clause:
        clauses.append(vessel_clause)
        params.extend(vessel_params)
    return " AND ".join(clauses), params


def _call_where(
    start_date: date,
    end_date: date,
    vessel_search: str,
) -> tuple[str, list[Any]]:
    clauses = [
        "c.arrival_timestamp >= ?",
        "c.arrival_timestamp < ? + INTERVAL '1 day'",
    ]
    params: list[Any] = [start_date, end_date]
    vessel_clause, vessel_params = _vessel_search_clause("c.mmsi", vessel_search)
    if vessel_clause:
        clauses.append(vessel_clause)
        params.extend(vessel_params)
    return " AND ".join(clauses), params


def _daily_where(
    start_date: date,
    end_date: date,
    vessel_search: str,
) -> tuple[str, list[Any]]:
    clauses = ["f.date_key BETWEEN ? AND ?"]
    params: list[Any] = [
        int(start_date.strftime("%Y%m%d")),
        int(end_date.strftime("%Y%m%d")),
    ]
    vessel_clause, vessel_params = _vessel_search_clause("f.mmsi", vessel_search)
    if vessel_clause:
        clauses.append(vessel_clause)
        params.extend(vessel_params)
    return " AND ".join(clauses), params


def _transponder_clause(
    column: str, transponder_class: str
) -> tuple[str, list[Any]]:
    if transponder_class == "All":
        return "", []
    if transponder_class == "Unknown":
        return f"{column} IS NULL", []
    return f"{column} = ?", [transponder_class]


def _fleet_position_where(
    start_date: date,
    end_date: date,
    vessel_search: str,
    transponder_class: str,
) -> tuple[str, list[Any]]:
    clauses = [
        "p.timestamp_utc >= ?",
        "p.timestamp_utc < ? + INTERVAL '1 day'",
    ]
    params: list[Any] = [start_date, end_date]
    vessel_clause, vessel_params = _vessel_search_clause("p.mmsi", vessel_search)
    if vessel_clause:
        clauses.append(vessel_clause)
        params.extend(vessel_params)
    class_clause, class_params = _transponder_clause(
        "p.transponder_class", transponder_class
    )
    if class_clause:
        clauses.append(class_clause)
        params.extend(class_params)
    return " AND ".join(clauses), params


def _fleet_activity_where(
    start_date: date,
    end_date: date,
    vessel_search: str,
    transponder_class: str,
) -> tuple[str, list[Any]]:
    clauses = [
        "f.activity_start_timestamp < ? + INTERVAL '1 day'",
        "f.activity_end_timestamp >= ?",
    ]
    params: list[Any] = [end_date, start_date]
    vessel_clause, vessel_params = _vessel_search_clause("f.mmsi", vessel_search)
    if vessel_clause:
        clauses.append(vessel_clause)
        params.extend(vessel_params)
    if transponder_class != "All":
        if transponder_class == "Unknown":
            class_sql = "p2.transponder_class IS NULL"
        else:
            class_sql = "p2.transponder_class = ?"
        clauses.append(
            "f.mmsi IN ("
            "SELECT DISTINCT p2.mmsi FROM fact_position_reports p2 "
            "WHERE p2.timestamp_utc >= ? "
            "AND p2.timestamp_utc < ? + INTERVAL '1 day' "
            f"AND {class_sql})"
        )
        params.extend([start_date, end_date])
        if transponder_class != "Unknown":
            params.append(transponder_class)
    return " AND ".join(clauses), params


def _confidence_clause(
    column: str, confidence_level: str
) -> tuple[str, list[Any]]:
    if confidence_level == "All":
        return "", []
    if confidence_level == "Unknown":
        return f"{column} IS NULL", []
    return f"{column} = ?", [confidence_level]


def _port_call_where(
    start_date: date,
    end_date: date,
    vessel_search: str,
    country: str,
    port_key: int,
    confidence_level: str,
) -> tuple[str, list[Any]]:
    clauses = [
        "c.arrival_timestamp >= ?",
        "c.arrival_timestamp < ? + INTERVAL '1 day'",
    ]
    params: list[Any] = [start_date, end_date]
    vessel_clause, vessel_params = _vessel_search_clause("c.mmsi", vessel_search)
    if vessel_clause:
        clauses.append(vessel_clause)
        params.extend(vessel_params)
    if country != "All":
        clauses.append(
            "c.port_key IN ("
            "SELECT port_key FROM dim_port WHERE country_code = ?)"
        )
        params.append(country)
    if port_key:
        clauses.append("c.port_key = ?")
        params.append(port_key)
    confidence_clause, confidence_params = _confidence_clause(
        "c.confidence_level", confidence_level
    )
    if confidence_clause:
        clauses.append(confidence_clause)
        params.extend(confidence_params)
    return " AND ".join(clauses), params


def _dim_vessel_filter(vessel_search: str) -> tuple[str, list[Any]]:
    term = vessel_search.strip()
    if not term:
        return "", []
    pattern = f"%{term}%"
    return (
        "WHERE (v.vessel_name ILIKE ? OR v.mmsi ILIKE ?)",
        [pattern, pattern],
    )


def vessel_type_label(code: Any) -> str:
    """Map an AIS vessel type code to a readable dashboard label."""
    if code is None or pd.isna(code):
        return "Unknown"
    value = int(code)
    if value == 30:
        return "Fishing"
    if value in (31, 32):
        return "Towing"
    if value == 33:
        return "Dredging"
    if value == 34:
        return "Diving"
    if value == 35:
        return "Military"
    if value == 36:
        return "Sailing"
    if value == 37:
        return "Pleasure craft"
    if 40 <= value <= 49:
        return "High speed craft"
    if value == 50:
        return "Pilot"
    if value == 51:
        return "Search and rescue"
    if value == 52:
        return "Tug"
    if value == 53:
        return "Port tender"
    if value == 54:
        return "Anti-pollution"
    if value == 55:
        return "Law enforcement"
    if value == 58:
        return "Medical"
    if 60 <= value <= 69:
        return "Passenger"
    if 70 <= value <= 79:
        return "Cargo"
    if 80 <= value <= 89:
        return "Tanker"
    if 90 <= value <= 99:
        return "Other"
    return str(value)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_date_bounds() -> tuple[date, date] | QueryError:
    """Return the earliest and latest event date in the serving copy."""
    result = query_df(
        """
        SELECT min(event_ts) AS min_ts, max(event_ts) AS max_ts
        FROM (
            SELECT timestamp_utc AS event_ts FROM fact_position_reports
            UNION ALL
            SELECT reported_at AS event_ts FROM fact_voyage_updates
            UNION ALL
            SELECT arrival_timestamp AS event_ts FROM fact_port_calls
        ) events
        WHERE event_ts IS NOT NULL
        """
    )
    if isinstance(result, QueryError):
        return result
    if result.empty or pd.isna(result.loc[0, "min_ts"]):
        today = datetime.now(timezone.utc).date()
        return today, today
    return result.loc[0, "min_ts"].date(), result.loc[0, "max_ts"].date()


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_freshness() -> datetime | None | QueryError:
    """Return the latest position timestamp in the serving copy."""
    result = query_df(
        "SELECT max(timestamp_utc) AS latest_position FROM fact_position_reports"
    )
    if isinstance(result, QueryError):
        return result
    if result.empty or pd.isna(result.loc[0, "latest_position"]):
        return None
    return result.loc[0, "latest_position"]


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_overview(
    start_date: date,
    end_date: date,
    vessel_search: str,
) -> OverviewData | QueryError:
    """Load the Overview page data for one date range and vessel search."""
    position_where, position_params = _position_where(
        start_date, end_date, vessel_search
    )
    call_where, call_params = _call_where(start_date, end_date, vessel_search)
    daily_where, daily_params = _daily_where(start_date, end_date, vessel_search)

    queries: dict[str, tuple[str, list[Any]]] = {
        "kpis": (
            f"""
            WITH positions AS (
                SELECT * FROM fact_position_reports p
                WHERE {position_where}
            ),
            calls AS (
                SELECT * FROM fact_port_calls c
                WHERE {call_where}
            )
            SELECT
                (SELECT count(*) FROM positions) AS positions,
                (SELECT count(DISTINCT mmsi) FROM positions) AS active_vessels,
                (SELECT count(DISTINCT port_key) FROM calls) AS ports_with_calls,
                (SELECT coalesce(sum(distance_from_previous_nm), 0)
                 FROM positions) AS total_distance_nm,
                (SELECT count(*) FROM calls) AS port_calls,
                (SELECT count(DISTINCT date(timestamp_utc))
                 FROM positions) AS active_days,
                (SELECT max(timestamp_utc)
                 FROM fact_position_reports) AS latest_position
            """,
            position_params + call_params,
        ),
        "positions_per_hour": (
            f"""
            SELECT
                extract(hour FROM p.timestamp_utc)::INTEGER AS hour,
                strftime(p.timestamp_utc, '%H:00') AS hour_label,
                count(*) AS positions
            FROM fact_position_reports p
            WHERE {position_where}
            GROUP BY 1, 2
            ORDER BY 1
            """,
            position_params,
        ),
        "positions_per_day": (
            f"""
            SELECT
                CAST(date_trunc('day', p.timestamp_utc) AS DATE) AS date,
                count(*) AS positions
            FROM fact_position_reports p
            WHERE {position_where}
            GROUP BY 1
            ORDER BY 1
            """,
            position_params,
        ),
        "active_vessels_per_hour": (
            f"""
            WITH per_hour AS (
                SELECT
                    date_trunc('hour', p.timestamp_utc) AS actual_hour,
                    count(DISTINCT p.mmsi) AS active_vessels
                FROM fact_position_reports p
                WHERE {position_where}
                GROUP BY 1
            )
            SELECT
                extract(hour FROM actual_hour)::INTEGER AS hour,
                strftime(actual_hour, '%H:00') AS hour_label,
                sum(active_vessels) AS active_vessels
            FROM per_hour
            GROUP BY 1, 2
            ORDER BY 1
            """,
            position_params,
        ),
        "active_vessels_per_day": (
            f"""
            SELECT
                d.date AS date,
                count(*) AS active_vessels
            FROM fact_daily_vessel_activity f
            JOIN dim_date d ON d.date_key = f.date_key
            WHERE {daily_where}
            GROUP BY d.date
            ORDER BY d.date
            """,
            daily_params,
        ),
        "transponder_counts": (
            f"""
            SELECT
                coalesce(p.transponder_class, 'Unknown') AS transponder_class,
                count(DISTINCT p.mmsi) AS vessels
            FROM fact_position_reports p
            WHERE {position_where}
            GROUP BY 1
            ORDER BY 2 DESC
            """,
            position_params,
        ),
        "area_counts": (
            f"""
            SELECT
                a.area_name AS maritime_area,
                count(*) AS observations
            FROM fact_position_reports p
            JOIN dim_maritime_area a
              ON a.maritime_area_key = p.maritime_area_key
            WHERE {position_where}
            GROUP BY 1
            ORDER BY 2 DESC
            LIMIT 10
            """,
            position_params,
        ),
        "latest_positions": (
            f"""
            SELECT
                p.mmsi,
                coalesce(nullif(trim(v.vessel_name), ''), p.mmsi) AS vessel_name,
                p.timestamp_utc,
                p.latitude,
                p.longitude,
                p.speed_over_ground,
                p.transponder_class
            FROM fact_position_reports p
            LEFT JOIN dim_vessel v ON v.mmsi = p.mmsi
            WHERE {position_where}
            QUALIFY row_number() OVER (
                PARTITION BY p.mmsi ORDER BY p.timestamp_utc DESC
            ) = 1
            ORDER BY p.timestamp_utc DESC
            LIMIT 5000
            """,
            position_params,
        ),
        "port_calls_per_hour": (
            f"""
            SELECT
                extract(hour FROM c.arrival_timestamp)::INTEGER AS hour,
                strftime(c.arrival_timestamp, '%H:00') AS hour_label,
                count(*) AS port_calls
            FROM fact_port_calls c
            WHERE {call_where}
            GROUP BY 1, 2
            ORDER BY 1
            """,
            call_params,
        ),
        "port_calls_per_day": (
            f"""
            SELECT
                CAST(date_trunc('day', c.arrival_timestamp) AS DATE) AS date,
                count(*) AS port_calls
            FROM fact_port_calls c
            WHERE {call_where}
            GROUP BY 1
            ORDER BY 1
            """,
            call_params,
        ),
    }

    results: dict[str, pd.DataFrame] = {}
    for name, (sql, params) in queries.items():
        result = query_df(sql, params)
        if isinstance(result, QueryError):
            return result
        results[name] = result

    kpi_row = results["kpis"].iloc[0].to_dict()
    return OverviewData(
        kpis=kpi_row,
        positions_per_hour=results["positions_per_hour"],
        positions_per_day=results["positions_per_day"],
        active_vessels_per_hour=results["active_vessels_per_hour"],
        active_vessels_per_day=results["active_vessels_per_day"],
        transponder_counts=results["transponder_counts"],
        area_counts=results["area_counts"],
        latest_positions=results["latest_positions"],
        port_calls_per_hour=results["port_calls_per_hour"],
        port_calls_per_day=results["port_calls_per_day"],
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_fleet_composition(
    vessel_search: str,
) -> FleetCompositionData | QueryError:
    """Load vessel type and length counts for the Overview fleet section."""
    vessel_filter, vessel_params = _dim_vessel_filter(vessel_search)
    length_filter = "WHERE v.length_meters IS NOT NULL"
    if vessel_filter:
        length_filter = f"{vessel_filter} AND v.length_meters IS NOT NULL"

    queries: dict[str, tuple[str, list[Any]]] = {
        "vessel_types": (
            f"""
            SELECT v.vessel_type_code, count(*) AS vessels
            FROM dim_vessel v
            {vessel_filter}
            GROUP BY v.vessel_type_code
            ORDER BY vessels DESC, v.vessel_type_code
            """,
            vessel_params,
        ),
        "vessel_lengths": (
            f"""
            SELECT v.length_meters
            FROM dim_vessel v
            {length_filter}
            """,
            vessel_params,
        ),
    }

    results: dict[str, pd.DataFrame] = {}
    for name, (sql, query_params) in queries.items():
        result = query_df(sql, query_params)
        if isinstance(result, QueryError):
            return result
        results[name] = result

    vessel_types = results["vessel_types"].copy()
    vessel_types["type_label"] = vessel_types["vessel_type_code"].apply(
        vessel_type_label
    )
    vessel_types = (
        vessel_types.groupby("type_label", as_index=False)["vessels"]
        .sum()
        .sort_values(["vessels", "type_label"], ascending=[False, True])
        .reset_index(drop=True)
    )

    return FleetCompositionData(
        vessel_types=vessel_types,
        vessel_lengths=results["vessel_lengths"],
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_vessel_options(vessel_search: str) -> list[dict[str, str]] | QueryError:
    """Return vessel choices, narrowed by the global vessel search."""
    sql = """
        SELECT mmsi,
               coalesce(nullif(trim(v.vessel_name), ''), v.mmsi) AS vessel_name
        FROM dim_vessel v
    """
    params: list[Any] = []
    term = vessel_search.strip()
    if term:
        sql += " WHERE v.vessel_name ILIKE ? OR v.mmsi ILIKE ?"
        pattern = f"%{term}%"
        params = [pattern, pattern]
    sql += (
        " ORDER BY (v.vessel_name IS NULL OR trim(v.vessel_name) = ''),"
        " vessel_name, mmsi"
    )

    result = query_df(sql, params)
    if isinstance(result, QueryError):
        return result
    return [
        {
            "mmsi": str(row.mmsi),
            "label": f"{row.vessel_name} ({row.mmsi})",
        }
        for row in result.itertuples(index=False)
    ]


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_movement(
    start_date: date,
    end_date: date,
    vessel_search: str,
    mmsi: str,
    transponder_class: str,
) -> MovementData | QueryError:
    """Load the Vessel movement page data for one filter combination."""
    vessel_params: list[Any] = [start_date, end_date, mmsi]
    fleet_where, fleet_params = _fleet_position_where(
        start_date, end_date, vessel_search, transponder_class
    )
    activity_where, activity_params = _fleet_activity_where(
        start_date, end_date, vessel_search, transponder_class
    )

    queries: dict[str, tuple[str, list[Any]]] = {
        "summary": (
            """
            WITH positions AS (
                SELECT * FROM fact_position_reports p
                WHERE p.timestamp_utc >= ?
                  AND p.timestamp_utc < ? + INTERVAL '1 day'
                  AND p.mmsi = ?
            )
            SELECT
                count(*) AS positions,
                coalesce(sum(distance_from_previous_nm), 0)
                    AS observed_distance_nm,
                avg(speed_over_ground) AS average_speed_knots,
                max(speed_over_ground) AS maximum_speed_knots,
                count(*) FILTER (WHERE is_signal_gap) AS signal_gaps,
                count(*) FILTER (WHERE is_invalid_movement)
                    AS invalid_movements,
                median(speed_difference_knots)
                    AS median_speed_difference_knots,
                quantile_cont(abs(speed_difference_knots), 0.95)
                    AS p95_absolute_speed_difference_knots,
                count(*) FILTER (
                    WHERE abs(speed_difference_knots) > 5
                ) AS speed_difference_over_5_knots
            FROM positions
            """,
            vessel_params,
        ),
        "positions": (
            """
            SELECT * FROM (
                SELECT
                    p.timestamp_utc,
                    p.latitude,
                    p.longitude,
                    p.speed_over_ground,
                    p.course_over_ground,
                    p.distance_from_previous_nm,
                    p.is_signal_gap,
                    p.is_invalid_movement
                FROM fact_position_reports p
                WHERE p.timestamp_utc >= ?
                  AND p.timestamp_utc < ? + INTERVAL '1 day'
                  AND p.mmsi = ?
                ORDER BY p.timestamp_utc DESC
                LIMIT 5000
            ) recent
            ORDER BY timestamp_utc
            """,
            vessel_params,
        ),
        "activity_segments": (
            """
            SELECT
                f.activity_start_timestamp,
                f.activity_end_timestamp,
                f.activity_state,
                f.duration_minutes
            FROM fact_vessel_activity f
            WHERE f.mmsi = ?
              AND f.activity_start_timestamp < ? + INTERVAL '1 day'
              AND coalesce(
                    f.activity_end_timestamp, f.activity_start_timestamp
                  ) >= ?
            ORDER BY f.activity_start_timestamp
            """,
            [mmsi, end_date, start_date],
        ),
        "fleet_speeds": (
            f"""
            SELECT p.speed_over_ground
            FROM fact_position_reports p
            WHERE {fleet_where}
              AND p.speed_over_ground IS NOT NULL
            """,
            fleet_params,
        ),
        "fleet_speed_pairs": (
            f"""
            SELECT
                p.speed_over_ground,
                p.calculated_speed_knots,
                p.speed_difference_knots
            FROM fact_position_reports p
            WHERE {fleet_where}
              AND p.speed_over_ground IS NOT NULL
              AND p.calculated_speed_knots IS NOT NULL
            """,
            fleet_params,
        ),
        "fleet_activity": (
            f"""
            SELECT
                f.activity_state,
                sum(f.duration_minutes) AS duration_minutes
            FROM fact_vessel_activity f
            WHERE {activity_where}
            GROUP BY 1
            ORDER BY 2 DESC
            """,
            activity_params,
        ),
    }

    results: dict[str, pd.DataFrame] = {}
    for name, (sql, params) in queries.items():
        result = query_df(sql, params)
        if isinstance(result, QueryError):
            return result
        results[name] = result

    row = results["summary"].iloc[0]
    kpis = {
        "positions": row["positions"],
        "observed_distance_nm": row["observed_distance_nm"],
        "average_speed_knots": row["average_speed_knots"],
        "maximum_speed_knots": row["maximum_speed_knots"],
        "signal_gaps": row["signal_gaps"],
        "invalid_movements": row["invalid_movements"],
    }
    quality = {
        "positions": row["positions"],
        "median_speed_difference_knots": row["median_speed_difference_knots"],
        "p95_absolute_speed_difference_knots": row[
            "p95_absolute_speed_difference_knots"
        ],
        "speed_difference_over_5_knots": row[
            "speed_difference_over_5_knots"
        ],
        "signal_gaps": row["signal_gaps"],
        "invalid_movements": row["invalid_movements"],
    }
    return MovementData(
        kpis=kpis,
        quality=quality,
        positions=results["positions"],
        activity_segments=results["activity_segments"],
        fleet_speeds=results["fleet_speeds"],
        fleet_speed_pairs=results["fleet_speed_pairs"],
        fleet_activity=results["fleet_activity"],
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_port_filter_options() -> PortFilterOptions | QueryError:
    """Return country, port, and confidence choices for the Ports page."""
    countries_result = query_df(
        """
        SELECT DISTINCT country_code
        FROM dim_port
        WHERE country_code IS NOT NULL
        ORDER BY 1
        """
    )
    if isinstance(countries_result, QueryError):
        return countries_result

    ports_result = query_df(
        """
        SELECT DISTINCT
            p.port_key,
            p.port_code,
            p.port_name,
            p.country_code
        FROM fact_port_calls c
        JOIN dim_port p ON p.port_key = c.port_key
        ORDER BY p.country_code, p.port_name, p.port_code
        """
    )
    if isinstance(ports_result, QueryError):
        return ports_result

    confidence_result = query_df(
        """
        SELECT DISTINCT coalesce(confidence_level, 'Unknown') AS confidence_level
        FROM fact_port_calls
        ORDER BY 1
        """
    )
    if isinstance(confidence_result, QueryError):
        return confidence_result

    return PortFilterOptions(
        countries=[str(value) for value in countries_result["country_code"]],
        ports=[
            {
                "port_key": int(row.port_key),
                "label": f"{row.port_name} ({row.port_code})",
                "country_code": row.country_code,
            }
            for row in ports_result.itertuples(index=False)
        ],
        confidence_levels=[
            str(value) for value in confidence_result["confidence_level"]
        ],
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_port_calls(
    start_date: date,
    end_date: date,
    vessel_search: str,
    country: str,
    port_key: int,
    confidence_level: str,
) -> PortCallData | QueryError:
    """Load the Ports and calls page data for one filter combination."""
    where, params = _port_call_where(
        start_date,
        end_date,
        vessel_search,
        country,
        port_key,
        confidence_level,
    )

    queries: dict[str, tuple[str, list[Any]]] = {
        "kpis": (
            f"""
            SELECT
                count(*) AS port_calls,
                count(DISTINCT c.mmsi) AS unique_vessels,
                count(DISTINCT c.port_key) AS unique_ports,
                median(
                    CASE WHEN c.is_open = false
                         THEN c.duration_minutes END
                ) AS median_dwell_minutes,
                count(*) FILTER (WHERE c.is_open) AS open_calls,
                count(*) FILTER (
                    WHERE c.destination_match_status = 'MATCHED'
                ) AS destination_matches
            FROM fact_port_calls c
            WHERE {where}
            """,
            params,
        ),
        "ports_map": (
            f"""
            SELECT
                p.port_key,
                p.port_code,
                p.port_name,
                p.country_code,
                p.latitude,
                p.longitude,
                count(*) AS calls
            FROM fact_port_calls c
            JOIN dim_port p ON p.port_key = c.port_key
            WHERE {where}
            GROUP BY
                p.port_key, p.port_code, p.port_name, p.country_code,
                p.latitude, p.longitude
            ORDER BY calls DESC, p.port_name
            """,
            params,
        ),
        "top_ports_by_calls": (
            f"""
            SELECT
                p.port_code,
                p.port_name,
                p.country_code,
                count(*) AS calls
            FROM fact_port_calls c
            JOIN dim_port p ON p.port_key = c.port_key
            WHERE {where}
            GROUP BY p.port_code, p.port_name, p.country_code
            ORDER BY calls DESC, p.port_name
            LIMIT 10
            """,
            params,
        ),
        "top_ports_by_dwell": (
            f"""
            SELECT
                p.port_code,
                p.port_name,
                p.country_code,
                median(c.duration_minutes) AS median_dwell_minutes,
                count(*) AS closed_calls
            FROM fact_port_calls c
            JOIN dim_port p ON p.port_key = c.port_key
            WHERE {where}
              AND c.is_open = false
              AND c.duration_minutes IS NOT NULL
            GROUP BY p.port_code, p.port_name, p.country_code
            ORDER BY median_dwell_minutes DESC, p.port_name
            LIMIT 10
            """,
            params,
        ),
        "calls_per_hour": (
            f"""
            SELECT
                extract(hour FROM c.arrival_timestamp)::INTEGER AS hour,
                strftime(c.arrival_timestamp, '%H:00') AS hour_label,
                count(*) AS port_calls
            FROM fact_port_calls c
            WHERE {where}
            GROUP BY 1, 2
            ORDER BY 1
            """,
            params,
        ),
        "calls_per_day": (
            f"""
            SELECT
                CAST(date_trunc('day', c.arrival_timestamp) AS DATE) AS date,
                count(*) AS port_calls
            FROM fact_port_calls c
            WHERE {where}
            GROUP BY 1
            ORDER BY 1
            """,
            params,
        ),
        "confidence_counts": (
            f"""
            SELECT
                coalesce(c.confidence_level, 'Unknown') AS confidence_level,
                count(*) AS calls
            FROM fact_port_calls c
            WHERE {where}
            GROUP BY 1
            ORDER BY 2 DESC
            """,
            params,
        ),
        "match_counts": (
            f"""
            SELECT
                coalesce(
                    c.destination_match_status, 'Unknown'
                ) AS destination_match_status,
                count(*) AS calls
            FROM fact_port_calls c
            WHERE {where}
            GROUP BY 1
            ORDER BY 2 DESC
            """,
            params,
        ),
        "calls": (
            f"""
            SELECT
                c.mmsi,
                coalesce(
                    nullif(trim(v.vessel_name), ''), c.mmsi
                ) AS vessel_name,
                p.port_code,
                p.port_name,
                p.country_code,
                c.arrival_timestamp,
                c.departure_timestamp,
                c.duration_minutes,
                c.positions_inside_port,
                c.confidence_level,
                c.is_open,
                c.destination_match_status
            FROM fact_port_calls c
            LEFT JOIN dim_vessel v ON v.mmsi = c.mmsi
            LEFT JOIN dim_port p ON p.port_key = c.port_key
            WHERE {where}
            ORDER BY c.arrival_timestamp DESC
            LIMIT 5000
            """,
            params,
        ),
        "repeat_visits": (
            f"""
            WITH filtered AS (
                SELECT
                    c.mmsi,
                    c.port_key,
                    c.arrival_timestamp,
                    c.departure_timestamp,
                    c.is_open
                FROM fact_port_calls c
                WHERE {where}
            ),
            ordered AS (
                SELECT
                    f.*,
                    lag(f.arrival_timestamp) OVER (
                        PARTITION BY f.mmsi, f.port_key
                        ORDER BY f.arrival_timestamp
                    ) AS previous_arrival,
                    lag(f.departure_timestamp) OVER (
                        PARTITION BY f.mmsi, f.port_key
                        ORDER BY f.arrival_timestamp
                    ) AS previous_departure,
                    lag(f.is_open) OVER (
                        PARTITION BY f.mmsi, f.port_key
                        ORDER BY f.arrival_timestamp
                    ) AS previous_is_open
                FROM filtered f
            )
            SELECT
                o.mmsi,
                coalesce(
                    nullif(trim(v.vessel_name), ''), o.mmsi
                ) AS vessel_name,
                p.port_code,
                p.port_name,
                p.country_code,
                o.port_key,
                count(*) AS call_count,
                min(o.arrival_timestamp) AS first_arrival,
                max(o.arrival_timestamp) AS last_arrival,
                median(
                    date_diff(
                        'second', o.previous_arrival, o.arrival_timestamp
                    ) / 86400.0
                ) AS median_days_between_arrivals,
                median(
                    CASE
                        WHEN o.previous_is_open = false
                         AND date_diff(
                                'second',
                                o.previous_departure,
                                o.arrival_timestamp
                             ) >= 0
                        THEN date_diff(
                                'second',
                                o.previous_departure,
                                o.arrival_timestamp
                             ) / 3600.0
                    END
                ) AS median_hours_between_calls
            FROM ordered o
            LEFT JOIN dim_vessel v ON v.mmsi = o.mmsi
            LEFT JOIN dim_port p ON p.port_key = o.port_key
            GROUP BY
                o.mmsi, v.vessel_name, o.port_key, p.port_code,
                p.port_name, p.country_code
            HAVING count(*) >= 2
            ORDER BY call_count DESC, vessel_name, p.port_name
            """,
            params,
        ),
    }

    results: dict[str, pd.DataFrame] = {}
    for name, (sql, query_params) in queries.items():
        result = query_df(sql, query_params)
        if isinstance(result, QueryError):
            return result
        results[name] = result

    row = results["kpis"].iloc[0]
    kpis = {
        "port_calls": row["port_calls"],
        "unique_vessels": row["unique_vessels"],
        "unique_ports": row["unique_ports"],
        "median_dwell_minutes": row["median_dwell_minutes"],
        "open_calls": row["open_calls"],
        "destination_matches": row["destination_matches"],
    }
    return PortCallData(
        kpis=kpis,
        ports_map=results["ports_map"],
        top_ports_by_calls=results["top_ports_by_calls"],
        top_ports_by_dwell=results["top_ports_by_dwell"],
        calls_per_hour=results["calls_per_hour"],
        calls_per_day=results["calls_per_day"],
        confidence_counts=results["confidence_counts"],
        match_counts=results["match_counts"],
        calls=results["calls"],
        repeat_visits=results["repeat_visits"],
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_port_directory(search: str) -> pd.DataFrame | QueryError:
    """Return the port reference directory, optionally narrowed by search."""
    sql = """
        SELECT port_code, port_name, country_code, latitude, longitude
        FROM dim_port
    """
    params: list[Any] = []
    term = search.strip()
    if term:
        sql += (
            " WHERE port_code ILIKE ?"
            " OR port_name ILIKE ?"
            " OR country_code ILIKE ?"
        )
        pattern = f"%{term}%"
        params = [pattern, pattern, pattern]
    sql += " ORDER BY port_name, port_code"
    return query_df(sql, params)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_daily_trends(
    start_date: date,
    end_date: date,
    vessel_search: str,
    mmsi: str,
) -> DailyTrendsData | QueryError:
    """Load the Daily trends page data for one filter combination."""
    daily_where, daily_params = _daily_where(start_date, end_date, vessel_search)
    position_where, position_params = _position_where(
        start_date, end_date, vessel_search
    )
    call_where, call_params = _call_where(start_date, end_date, vessel_search)
    if mmsi:
        daily_where += " AND f.mmsi = ?"
        daily_params.append(mmsi)
        position_where += " AND p.mmsi = ?"
        position_params.append(mmsi)
        call_where += " AND c.mmsi = ?"
        call_params.append(mmsi)

    segment_clauses = [
        "a.activity_state IN ("
        "'STATIONARY', 'SLOW_MOVEMENT', 'MOVING', 'HIGH_SPEED')",
        "a.activity_end_timestamp > a.activity_start_timestamp",
        "a.activity_end_timestamp >= ?",
        "a.activity_start_timestamp < ? + INTERVAL '1 day'",
    ]
    segment_params: list[Any] = [start_date, end_date]
    segment_vessel, segment_vessel_params = _vessel_search_clause(
        "a.mmsi", vessel_search
    )
    if segment_vessel:
        segment_clauses.append(segment_vessel)
        segment_params.extend(segment_vessel_params)
    if mmsi:
        segment_clauses.append("a.mmsi = ?")
        segment_params.append(mmsi)
    segment_where = " AND ".join(segment_clauses)

    gap_clauses = [
        "coalesce(f.is_signal_gap, false)",
        "f.previous_timestamp_utc IS NOT NULL",
        "f.timestamp_utc > f.previous_timestamp_utc",
        "f.timestamp_utc >= ?",
        "f.previous_timestamp_utc < ? + INTERVAL '1 day'",
    ]
    gap_params: list[Any] = [start_date, end_date]
    gap_vessel, gap_vessel_params = _vessel_search_clause(
        "f.mmsi", vessel_search
    )
    if gap_vessel:
        gap_clauses.append(gap_vessel)
        gap_params.extend(gap_vessel_params)
    if mmsi:
        gap_clauses.append("f.mmsi = ?")
        gap_params.append(mmsi)
    gap_where = " AND ".join(gap_clauses)

    queries: dict[str, tuple[str, list[Any]]] = {
        "kpis": (
            f"""
            WITH daily AS (
                SELECT * FROM fact_daily_vessel_activity f
                WHERE {daily_where}
            ),
            positions AS (
                SELECT * FROM fact_position_reports p
                WHERE {position_where}
            ),
            calls AS (
                SELECT * FROM fact_port_calls c
                WHERE {call_where}
            )
            SELECT
                (SELECT count(*) FROM daily) AS active_vessel_days,
                (SELECT coalesce(sum(distance_traveled_nm), 0)
                 FROM daily) AS total_distance_nm,
                (SELECT coalesce(sum(
                    coalesce(moving_minutes, 0)
                    + coalesce(stationary_minutes, 0)
                    + coalesce(slow_movement_minutes, 0)
                    + coalesce(high_speed_minutes, 0)
                ), 0) FROM daily) AS total_activity_minutes,
                (SELECT coalesce(sum(signal_gap_minutes), 0)
                 FROM daily) AS total_signal_gap_minutes,
                (SELECT avg(speed_over_ground) FROM positions
                 WHERE speed_over_ground IS NOT NULL)
                    AS average_speed_knots,
                (SELECT count(*) FROM calls) AS port_calls
            """,
            daily_params + position_params + call_params,
        ),
        "active_vessels_per_hour": (
            f"""
            WITH per_hour AS (
                SELECT
                    date_trunc('hour', p.timestamp_utc) AS actual_hour,
                    count(DISTINCT p.mmsi) AS active_vessels
                FROM fact_position_reports p
                WHERE {position_where}
                GROUP BY 1
            )
            SELECT
                extract(hour FROM actual_hour)::INTEGER AS hour,
                strftime(actual_hour, '%H:00') AS hour_label,
                sum(active_vessels) AS active_vessels
            FROM per_hour
            GROUP BY 1, 2
            ORDER BY 1
            """,
            position_params,
        ),
        "active_vessels_per_day": (
            f"""
            SELECT
                d.date AS date,
                count(*) AS active_vessels
            FROM fact_daily_vessel_activity f
            JOIN dim_date d ON d.date_key = f.date_key
            WHERE {daily_where}
            GROUP BY d.date
            ORDER BY d.date
            """,
            daily_params,
        ),
        "distance_per_hour": (
            f"""
            WITH ordered AS (
                SELECT
                    p.mmsi,
                    date_trunc('hour', p.timestamp_utc) AS actual_hour,
                    extract(hour FROM p.timestamp_utc)::INTEGER AS hour,
                    p.distance_from_previous_nm,
                    row_number() OVER (
                        PARTITION BY
                            p.mmsi, date_trunc('hour', p.timestamp_utc)
                        ORDER BY p.timestamp_utc
                    ) AS position_rank
                FROM fact_position_reports p
                WHERE {position_where}
            )
            SELECT
                hour,
                strftime(min(actual_hour), '%H:00') AS hour_label,
                coalesce(sum(
                    CASE
                        WHEN position_rank > 1
                        THEN coalesce(distance_from_previous_nm, 0.0)
                    END
                ), 0) AS distance_nm
            FROM ordered
            GROUP BY hour
            ORDER BY hour
            """,
            position_params,
        ),
        "distance_per_day": (
            f"""
            SELECT
                d.date AS date,
                coalesce(sum(f.distance_traveled_nm), 0) AS distance_nm
            FROM fact_daily_vessel_activity f
            JOIN dim_date d ON d.date_key = f.date_key
            WHERE {daily_where}
            GROUP BY d.date
            ORDER BY d.date
            """,
            daily_params,
        ),
        "activity_minutes_per_hour": (
            f"""
            WITH segments AS (
                SELECT
                    a.mmsi,
                    a.activity_state,
                    a.activity_start_timestamp AS start_ts,
                    a.activity_end_timestamp AS end_ts
                FROM fact_vessel_activity a
                WHERE {segment_where}
            ),
            expanded AS (
                SELECT
                    s.start_ts,
                    s.end_ts,
                    s.activity_state,
                    h.hour_start
                FROM segments s
                CROSS JOIN LATERAL (
                    SELECT unnest(generate_series(
                        date_trunc('hour', s.start_ts),
                        date_trunc('hour', s.end_ts),
                        INTERVAL 1 HOUR
                    )) AS hour_start
                ) h
            ),
            split_minutes AS (
                SELECT
                    e.hour_start,
                    e.activity_state,
                    date_diff(
                        'millisecond',
                        greatest(e.start_ts, e.hour_start),
                        least(e.end_ts, e.hour_start + INTERVAL 1 HOUR)
                    ) / 60000.0 AS minutes
                FROM expanded e
                WHERE least(e.end_ts, e.hour_start + INTERVAL 1 HOUR)
                    > greatest(e.start_ts, e.hour_start)
            )
            SELECT
                extract(hour FROM hour_start)::INTEGER AS hour,
                strftime(min(hour_start), '%H:00') AS hour_label,
                CASE activity_state
                    WHEN 'MOVING' THEN 'Moving'
                    WHEN 'SLOW_MOVEMENT' THEN 'Slow movement'
                    WHEN 'STATIONARY' THEN 'Stationary'
                    WHEN 'HIGH_SPEED' THEN 'High speed'
                END AS movement_type,
                sum(minutes) AS minutes
            FROM split_minutes
            GROUP BY hour, activity_state
            ORDER BY hour, movement_type
            """,
            segment_params,
        ),
        "activity_minutes_per_day": (
            f"""
            WITH daily AS (
                SELECT
                    f.date_key,
                    f.moving_minutes,
                    f.stationary_minutes,
                    f.slow_movement_minutes,
                    f.high_speed_minutes
                FROM fact_daily_vessel_activity f
                WHERE {daily_where}
            ),
            types AS (
                SELECT * FROM (VALUES
                    ('Moving', 1),
                    ('Slow movement', 2),
                    ('Stationary', 3),
                    ('High speed', 4)
                ) AS t(movement_type, type_order)
            )
            SELECT
                d.date AS date,
                t.movement_type,
                coalesce(sum(
                    CASE t.movement_type
                        WHEN 'Moving' THEN f.moving_minutes
                        WHEN 'Slow movement' THEN f.slow_movement_minutes
                        WHEN 'Stationary' THEN f.stationary_minutes
                        WHEN 'High speed' THEN f.high_speed_minutes
                    END
                ), 0) AS minutes
            FROM daily f
            CROSS JOIN types t
            JOIN dim_date d ON d.date_key = f.date_key
            GROUP BY d.date, t.movement_type, t.type_order
            ORDER BY d.date, t.type_order
            """,
            daily_params,
        ),
        "port_calls_per_hour": (
            f"""
            SELECT
                extract(hour FROM c.arrival_timestamp)::INTEGER AS hour,
                strftime(c.arrival_timestamp, '%H:00') AS hour_label,
                count(*) AS port_calls
            FROM fact_port_calls c
            WHERE {call_where}
            GROUP BY 1, 2
            ORDER BY 1
            """,
            call_params,
        ),
        "port_calls_per_day": (
            f"""
            SELECT
                CAST(date_trunc('day', c.arrival_timestamp) AS DATE) AS date,
                count(*) AS port_calls
            FROM fact_port_calls c
            WHERE {call_where}
            GROUP BY 1
            ORDER BY 1
            """,
            call_params,
        ),
        "signal_gap_per_hour": (
            f"""
            WITH gaps AS (
                SELECT
                    f.previous_timestamp_utc AS start_ts,
                    f.timestamp_utc AS end_ts
                FROM fact_position_reports f
                WHERE {gap_where}
            ),
            expanded AS (
                SELECT
                    g.start_ts,
                    g.end_ts,
                    h.hour_start
                FROM gaps g
                CROSS JOIN LATERAL (
                    SELECT unnest(generate_series(
                        date_trunc('hour', g.start_ts),
                        date_trunc('hour', g.end_ts),
                        INTERVAL 1 HOUR
                    )) AS hour_start
                ) h
            ),
            split_minutes AS (
                SELECT
                    e.hour_start,
                    date_diff(
                        'millisecond',
                        greatest(e.start_ts, e.hour_start),
                        least(e.end_ts, e.hour_start + INTERVAL 1 HOUR)
                    ) / 60000.0 AS minutes
                FROM expanded e
                WHERE least(e.end_ts, e.hour_start + INTERVAL 1 HOUR)
                    > greatest(e.start_ts, e.hour_start)
            )
            SELECT
                extract(hour FROM hour_start)::INTEGER AS hour,
                strftime(min(hour_start), '%H:00') AS hour_label,
                sum(minutes) AS signal_gap_minutes
            FROM split_minutes
            GROUP BY hour
            ORDER BY hour
            """,
            gap_params,
        ),
        "signal_gap_per_day": (
            f"""
            SELECT
                d.date AS date,
                coalesce(sum(f.signal_gap_minutes), 0)
                    AS signal_gap_minutes
            FROM fact_daily_vessel_activity f
            JOIN dim_date d ON d.date_key = f.date_key
            WHERE {daily_where}
            GROUP BY d.date
            ORDER BY d.date
            """,
            daily_params,
        ),
        "top_vessels_by_distance": (
            f"""
            SELECT
                f.mmsi,
                coalesce(nullif(trim(v.vessel_name), ''), f.mmsi)
                    AS vessel_name,
                coalesce(sum(f.distance_traveled_nm), 0) AS distance_nm
            FROM fact_daily_vessel_activity f
            LEFT JOIN dim_vessel v ON v.mmsi = f.mmsi
            WHERE {daily_where}
            GROUP BY f.mmsi, v.vessel_name
            ORDER BY distance_nm DESC, vessel_name
            LIMIT 10
            """,
            daily_params,
        ),
    }

    results: dict[str, pd.DataFrame] = {}
    for name, (sql, params) in queries.items():
        result = query_df(sql, params)
        if isinstance(result, QueryError):
            return result
        results[name] = result

    row = results["kpis"].iloc[0]
    kpis = {
        "active_vessel_days": row["active_vessel_days"],
        "total_distance_nm": row["total_distance_nm"],
        "total_activity_minutes": row["total_activity_minutes"],
        "total_signal_gap_minutes": row["total_signal_gap_minutes"],
        "average_speed_knots": row["average_speed_knots"],
        "port_calls": row["port_calls"],
    }
    return DailyTrendsData(
        kpis=kpis,
        active_vessels_per_hour=results["active_vessels_per_hour"],
        active_vessels_per_day=results["active_vessels_per_day"],
        distance_per_hour=results["distance_per_hour"],
        distance_per_day=results["distance_per_day"],
        activity_minutes_per_hour=results["activity_minutes_per_hour"],
        activity_minutes_per_day=results["activity_minutes_per_day"],
        port_calls_per_hour=results["port_calls_per_hour"],
        port_calls_per_day=results["port_calls_per_day"],
        signal_gap_per_hour=results["signal_gap_per_hour"],
        signal_gap_per_day=results["signal_gap_per_day"],
        top_vessels_by_distance=results["top_vessels_by_distance"],
    )


def _coverage_value(value: Any, total: int | None = None) -> str:
    """Format a coverage count, optionally with a share of the total."""
    if value is None or pd.isna(value):
        return "No data"
    count = int(value)
    text = f"{count:,}"
    if total is None:
        return text
    if total == 0:
        return f"{text} (n/a)"
    return f"{text} ({count / total * 100:.1f}%)"


def _coverage_range(start: Any, end: Any) -> str:
    """Format the position date range for the coverage table."""
    if start is None or end is None or pd.isna(start) or pd.isna(end):
        return "No data"
    start_text = pd.Timestamp(start).strftime("%Y-%m-%d %H:%M")
    end_text = pd.Timestamp(end).strftime("%Y-%m-%d %H:%M")
    return f"{start_text} to {end_text} UTC"


def _coverage_timestamp(value: Any) -> str:
    """Format one timestamp for the coverage table."""
    if value is None or pd.isna(value):
        return "No data"
    return pd.Timestamp(value).strftime("%Y-%m-%d %H:%M UTC")


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_coverage() -> CoverageData | QueryError:
    """Load coverage checks and the transponder comparison for the full copy."""
    row_counts = query_df(
        """
        SELECT 'dim_vessel' AS table_name, count(*) AS rows FROM dim_vessel
        UNION ALL SELECT 'dim_port', count(*) FROM dim_port
        UNION ALL SELECT 'dim_maritime_area', count(*) FROM dim_maritime_area
        UNION ALL SELECT 'dim_date', count(*) FROM dim_date
        UNION ALL SELECT 'fact_position_reports', count(*)
            FROM fact_position_reports
        UNION ALL SELECT 'fact_voyage_updates', count(*)
            FROM fact_voyage_updates
        UNION ALL SELECT 'fact_vessel_activity', count(*)
            FROM fact_vessel_activity
        UNION ALL SELECT 'fact_daily_vessel_activity', count(*)
            FROM fact_daily_vessel_activity
        UNION ALL SELECT 'fact_port_calls', count(*) FROM fact_port_calls
        """
    )
    if isinstance(row_counts, QueryError):
        return row_counts

    metrics = query_df(
        """
        WITH positions AS (
            SELECT * FROM fact_position_reports
        ),
        position_mmsis AS (
            SELECT DISTINCT mmsi FROM positions
        ),
        named AS (
            SELECT p.mmsi, v.vessel_name
            FROM position_mmsis p
            LEFT JOIN dim_vessel v ON v.mmsi = p.mmsi
        )
        SELECT
            (SELECT count(*) FROM positions) AS positions,
            (SELECT count(*) FROM positions
             WHERE maritime_area_key IS NOT NULL) AS positions_with_area,
            (SELECT count(*) FROM positions
             WHERE within_port_radius IS TRUE) AS positions_inside_port,
            (SELECT count(*) FROM positions
             WHERE speed_over_ground IS NOT NULL) AS positions_with_speed,
            (SELECT count(*) FROM position_mmsis) AS position_mmsis,
            (SELECT count(*) FROM named
             WHERE vessel_name IS NOT NULL
               AND trim(vessel_name) <> '') AS position_mmsis_named,
            (SELECT count(*) FROM fact_voyage_updates) AS voyage_updates,
            (SELECT count(*) FROM fact_voyage_updates
             WHERE eta_resolved_at IS NOT NULL) AS voyage_updates_with_eta,
            (SELECT count(*) FROM fact_port_calls) AS port_calls,
            (SELECT count(*) FROM fact_port_calls
             WHERE destination_match_status = 'MATCHED')
                AS port_calls_matched,
            (SELECT count(DISTINCT mmsi) FROM dim_vessel
             WHERE NOT regexp_matches(mmsi, '^[0-9]{9}$'))
                AS non_9_digit_mmsi,
            (SELECT min(timestamp_utc) FROM fact_position_reports)
                AS min_position_ts,
            (SELECT max(timestamp_utc) FROM fact_position_reports)
                AS max_position_ts,
            (SELECT max(updated_at) FROM dim_vessel)
                AS max_vessel_updated_at
        """
    )
    if isinstance(metrics, QueryError):
        return metrics

    comparison = query_df(
        """
        SELECT
            coalesce(transponder_class, 'Unknown') AS transponder_class,
            count(*) AS positions,
            count(DISTINCT mmsi) AS vessels,
            avg(speed_over_ground) AS average_reported_speed_knots,
            avg(calculated_speed_knots) AS average_calculated_speed_knots,
            count(*) FILTER (WHERE is_signal_gap) AS signal_gaps,
            count(*) FILTER (WHERE is_invalid_movement) AS invalid_movements
        FROM fact_position_reports
        GROUP BY 1
        ORDER BY positions DESC, transponder_class
        """
    )
    if isinstance(comparison, QueryError):
        return comparison

    counts = {
        str(row.table_name): int(row.rows)
        for row in row_counts.itertuples(index=False)
    }
    row = metrics.iloc[0]
    positions = int(row["positions"])
    position_mmsis = int(row["position_mmsis"])
    voyage_updates = int(row["voyage_updates"])
    port_calls = int(row["port_calls"])

    coverage_rows: list[dict[str, str]] = []
    for table in GOLD_TABLES:
        coverage_rows.append(
            {
                "Section": "Gold tables",
                "Check": table,
                "Value": f"{counts.get(table, 0):,}",
            }
        )

    coverage_rows.extend(
        [
            {
                "Section": "Positions",
                "Check": "Position date range",
                "Value": _coverage_range(
                    row["min_position_ts"], row["max_position_ts"]
                ),
            },
            {
                "Section": "Positions",
                "Check": "With maritime area",
                "Value": _coverage_value(
                    row["positions_with_area"], positions
                ),
            },
            {
                "Section": "Positions",
                "Check": "Without maritime area",
                "Value": _coverage_value(
                    positions - int(row["positions_with_area"]), positions
                ),
            },
            {
                "Section": "Positions",
                "Check": "Inside any port radius",
                "Value": _coverage_value(
                    row["positions_inside_port"], positions
                ),
            },
            {
                "Section": "Positions",
                "Check": "Outside any port radius",
                "Value": _coverage_value(
                    positions - int(row["positions_inside_port"]), positions
                ),
            },
            {
                "Section": "Positions",
                "Check": "With reported speed",
                "Value": _coverage_value(
                    row["positions_with_speed"], positions
                ),
            },
            {
                "Section": "Positions",
                "Check": "Without reported speed",
                "Value": _coverage_value(
                    positions - int(row["positions_with_speed"]), positions
                ),
            },
            {
                "Section": "Vessels",
                "Check": "Position MMSIs",
                "Value": f"{position_mmsis:,}",
            },
            {
                "Section": "Vessels",
                "Check": "With a name",
                "Value": _coverage_value(
                    row["position_mmsis_named"], position_mmsis
                ),
            },
            {
                "Section": "Vessels",
                "Check": "Without a name",
                "Value": _coverage_value(
                    position_mmsis - int(row["position_mmsis_named"]),
                    position_mmsis,
                ),
            },
            {
                "Section": "Voyage updates",
                "Check": "With resolved ETA",
                "Value": _coverage_value(
                    row["voyage_updates_with_eta"], voyage_updates
                ),
            },
            {
                "Section": "Voyage updates",
                "Check": "Without resolved ETA",
                "Value": _coverage_value(
                    voyage_updates - int(row["voyage_updates_with_eta"]),
                    voyage_updates,
                ),
            },
            {
                "Section": "Port calls",
                "Check": "With destination match",
                "Value": _coverage_value(
                    row["port_calls_matched"], port_calls
                ),
            },
            {
                "Section": "Port calls",
                "Check": "Without destination match",
                "Value": _coverage_value(
                    port_calls - int(row["port_calls_matched"]), port_calls
                ),
            },
            {
                "Section": "MMSIs",
                "Check": "Non-9-digit MMSIs",
                "Value": _coverage_value(row["non_9_digit_mmsi"]),
            },
            {
                "Section": "Freshness",
                "Check": "Max position timestamp",
                "Value": _coverage_timestamp(row["max_position_ts"]),
            },
            {
                "Section": "Freshness",
                "Check": "Max vessel updated at",
                "Value": _coverage_timestamp(row["max_vessel_updated_at"]),
            },
        ]
    )

    return CoverageData(
        coverage=pd.DataFrame(coverage_rows),
        transponder_comparison=comparison,
    )
