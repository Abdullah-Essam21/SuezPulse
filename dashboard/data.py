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


@dataclass(frozen=True)
class QueryError:
    """A friendly error returned by the query layer."""

    message: str
    detail: str = ""


@dataclass
class OverviewData:
    """Everything the Overview page needs for one filter combination."""

    kpis: dict[str, Any]
    positions_per_day: pd.DataFrame
    active_vessels_per_day: pd.DataFrame
    transponder_counts: pd.DataFrame
    area_counts: pd.DataFrame
    latest_positions: pd.DataFrame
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
    calls_per_day: pd.DataFrame
    confidence_counts: pd.DataFrame
    match_counts: pd.DataFrame
    calls: pd.DataFrame
    repeat_visits: pd.DataFrame


@dataclass
class VoyageData:
    """Everything the Voyages and fleet page needs for one filter combination."""

    kpis: dict[str, Any]
    destinations: pd.DataFrame
    eta_per_day: pd.DataFrame
    draughts: pd.DataFrame
    updates: pd.DataFrame
    vessel_types: pd.DataFrame
    vessel_lengths: pd.DataFrame
    vessels: pd.DataFrame


@dataclass
class AtonData:
    """AtoN locations and type counts, independent of the page filters."""

    locations: pd.DataFrame
    type_counts: pd.DataFrame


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


def _voyage_where(
    start_date: date,
    end_date: date,
    vessel_search: str,
    mmsi: str,
    destination_search: str,
) -> tuple[str, list[Any]]:
    clauses = [
        "f.reported_at >= ?",
        "f.reported_at < ? + INTERVAL '1 day'",
        "f.mmsi = ?",
    ]
    params: list[Any] = [start_date, end_date, mmsi]
    vessel_clause, vessel_params = _vessel_search_clause("f.mmsi", vessel_search)
    if vessel_clause:
        clauses.append(vessel_clause)
        params.extend(vessel_params)
    term = destination_search.strip()
    if term:
        clauses.append("f.destination ILIKE ?")
        params.append(f"%{term}%")
    return " AND ".join(clauses), params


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
        positions_per_day=results["positions_per_day"],
        active_vessels_per_day=results["active_vessels_per_day"],
        transponder_counts=results["transponder_counts"],
        area_counts=results["area_counts"],
        latest_positions=results["latest_positions"],
        port_calls_per_day=results["port_calls_per_day"],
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
def load_voyages(
    start_date: date,
    end_date: date,
    vessel_search: str,
    mmsi: str,
    destination_search: str,
) -> VoyageData | QueryError:
    """Load the Voyages and fleet page data for one filter combination."""
    voyage_where, voyage_params = _voyage_where(
        start_date,
        end_date,
        vessel_search,
        mmsi,
        destination_search,
    )
    vessel_filter, vessel_params = _dim_vessel_filter(vessel_search)
    length_filter = "WHERE v.length_meters IS NOT NULL"
    if vessel_filter:
        length_filter = f"{vessel_filter} AND v.length_meters IS NOT NULL"

    queries: dict[str, tuple[str, list[Any]]] = {
        "kpis": (
            f"""
            WITH filtered AS (
                SELECT * FROM fact_voyage_updates f
                WHERE {voyage_where}
            )
            SELECT
                count(*) AS voyage_updates,
                count(DISTINCT mmsi) AS unique_vessels,
                count(*) FILTER (
                    WHERE destination IS NOT NULL
                      AND trim(destination) <> ''
                ) AS updates_with_destination,
                count(*) FILTER (WHERE eta_resolved_at IS NOT NULL)
                    AS updates_with_eta,
                count(*) FILTER (WHERE draught_meters IS NOT NULL)
                    AS updates_with_draught,
                (SELECT count(*) FROM dim_vessel v {vessel_filter})
                    AS vessels_with_dimension
            FROM filtered
            """,
            voyage_params + vessel_params,
        ),
        "destinations": (
            f"""
            SELECT f.destination, count(*) AS updates
            FROM fact_voyage_updates f
            WHERE {voyage_where}
              AND f.destination IS NOT NULL
              AND trim(f.destination) <> ''
            GROUP BY f.destination
            ORDER BY updates DESC, f.destination
            LIMIT 10
            """,
            voyage_params,
        ),
        "eta_per_day": (
            f"""
            WITH filtered AS (
                SELECT * FROM fact_voyage_updates f
                WHERE {voyage_where}
            ),
            latest AS (
                SELECT max(reported_at) AS latest_reported_at
                FROM filtered
            )
            SELECT
                CAST(f.eta_resolved_at AS DATE) AS date,
                count(*) AS resolved_etas
            FROM filtered f
            CROSS JOIN latest l
            WHERE l.latest_reported_at IS NOT NULL
              AND f.eta_resolved_at >= l.latest_reported_at
              AND f.eta_resolved_at < l.latest_reported_at + INTERVAL '7 days'
            GROUP BY 1
            ORDER BY 1
            """,
            voyage_params,
        ),
        "draughts": (
            f"""
            SELECT f.draught_meters
            FROM fact_voyage_updates f
            WHERE {voyage_where}
              AND f.draught_meters IS NOT NULL
            """,
            voyage_params,
        ),
        "updates": (
            f"""
            SELECT
                f.mmsi,
                coalesce(nullif(trim(v.vessel_name), ''), f.mmsi)
                    AS vessel_name,
                f.reported_at,
                f.destination,
                f.eta_resolved_at,
                f.draught_meters
            FROM fact_voyage_updates f
            LEFT JOIN dim_vessel v ON v.mmsi = f.mmsi
            WHERE {voyage_where}
            ORDER BY f.reported_at DESC
            LIMIT 5000
            """,
            voyage_params,
        ),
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
        "vessels": (
            f"""
            SELECT
                v.mmsi,
                coalesce(nullif(trim(v.vessel_name), ''), v.mmsi)
                    AS vessel_name,
                v.call_sign,
                v.imo,
                v.vessel_type_code,
                v.length_meters,
                v.width_meters,
                v.destination,
                v.eta_resolved_at,
                v.draught_meters,
                v.voyage_updated_at
            FROM dim_vessel v
            {vessel_filter}
            ORDER BY (v.vessel_name IS NULL OR trim(v.vessel_name) = ''),
                     v.vessel_name, v.mmsi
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

    row = results["kpis"].iloc[0]
    kpis = {
        "voyage_updates": row["voyage_updates"],
        "unique_vessels": row["unique_vessels"],
        "updates_with_destination": row["updates_with_destination"],
        "updates_with_eta": row["updates_with_eta"],
        "updates_with_draught": row["updates_with_draught"],
        "vessels_with_dimension": row["vessels_with_dimension"],
    }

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

    vessels = results["vessels"].copy()
    vessels["type_label"] = vessels["vessel_type_code"].apply(vessel_type_label)

    return VoyageData(
        kpis=kpis,
        destinations=results["destinations"],
        eta_per_day=results["eta_per_day"],
        draughts=results["draughts"],
        updates=results["updates"],
        vessel_types=vessel_types,
        vessel_lengths=results["vessel_lengths"],
        vessels=vessels,
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_aton() -> AtonData | QueryError:
    """Load AtoN reference rows and type counts, ignoring page filters."""
    locations = query_df(
        """
        SELECT mmsi, name, aton_type_code, latitude, longitude
        FROM dim_aid_to_navigation
        WHERE latitude IS NOT NULL
          AND longitude IS NOT NULL
        ORDER BY aton_type_code, name, mmsi
        """
    )
    if isinstance(locations, QueryError):
        return locations

    type_counts = query_df(
        """
        SELECT
            coalesce(CAST(aton_type_code AS VARCHAR), 'Unknown') AS aton_type,
            count(*) AS count
        FROM dim_aid_to_navigation
        GROUP BY 1
        ORDER BY 2 DESC, 1
        """
    )
    if isinstance(type_counts, QueryError):
        return type_counts

    return AtonData(locations=locations, type_counts=type_counts)
