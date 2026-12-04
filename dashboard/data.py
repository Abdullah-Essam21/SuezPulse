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
