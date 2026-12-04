"""Shared throw-away serving fixture for dashboard tests."""

from __future__ import annotations

from datetime import date

import duckdb


def create_serving_fixture(path: str) -> None:
    """Create a small serving copy with two days and two vessels."""
    con = duckdb.connect(path)
    con.execute(
        "CREATE TABLE dim_vessel (mmsi VARCHAR PRIMARY KEY, vessel_name VARCHAR)"
    )
    con.execute(
        "CREATE TABLE dim_date (date_key INTEGER PRIMARY KEY, date DATE NOT NULL)"
    )
    con.execute(
        """
        CREATE TABLE dim_maritime_area (
            maritime_area_key BIGINT PRIMARY KEY,
            area_name VARCHAR NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE fact_position_reports (
            mmsi VARCHAR,
            timestamp_utc TIMESTAMP,
            latitude DOUBLE,
            longitude DOUBLE,
            speed_over_ground FLOAT,
            transponder_class VARCHAR,
            distance_from_previous_nm DOUBLE,
            maritime_area_key BIGINT
        )
        """
    )
    con.execute(
        "CREATE TABLE fact_voyage_updates (mmsi VARCHAR, reported_at TIMESTAMP)"
    )
    con.execute(
        """
        CREATE TABLE fact_port_calls (
            mmsi VARCHAR,
            port_key BIGINT,
            arrival_timestamp TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE fact_daily_vessel_activity (
            date_key INTEGER,
            mmsi VARCHAR
        )
        """
    )

    con.executemany(
        "INSERT INTO dim_vessel VALUES (?, ?)",
        [("111111111", "ALPHA"), ("222222222", "BETA")],
    )
    con.executemany(
        "INSERT INTO dim_date VALUES (?, ?)",
        [(20240101, date(2024, 1, 1)), (20240102, date(2024, 1, 2))],
    )
    con.execute("INSERT INTO dim_maritime_area VALUES (1, 'Area One')")
    con.executemany(
        "INSERT INTO fact_position_reports VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                "111111111",
                "2024-01-01 10:00:00",
                1.0,
                103.0,
                5.0,
                "A",
                1.0,
                1,
            ),
            (
                "111111111",
                "2024-01-01 11:00:00",
                1.1,
                103.1,
                6.0,
                "A",
                2.0,
                1,
            ),
            (
                "222222222",
                "2024-01-02 00:00:00",
                2.0,
                104.0,
                7.0,
                "B",
                3.0,
                1,
            ),
        ],
    )
    con.executemany(
        "INSERT INTO fact_voyage_updates VALUES (?, ?)",
        [
            ("111111111", "2024-01-01 09:00:00"),
            ("222222222", "2024-01-02 00:00:00"),
        ],
    )
    con.executemany(
        "INSERT INTO fact_port_calls VALUES (?, ?, ?)",
        [
            ("111111111", 10, "2024-01-01 12:00:00"),
            ("222222222", 20, "2024-01-02 01:00:00"),
        ],
    )
    con.executemany(
        "INSERT INTO fact_daily_vessel_activity VALUES (?, ?)",
        [(20240101, "111111111"), (20240102, "222222222")],
    )
    con.close()
