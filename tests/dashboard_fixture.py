"""Shared throw-away serving fixture for dashboard tests."""

from __future__ import annotations

from datetime import date

import duckdb


def create_serving_fixture(path: str) -> None:
    """Create a small serving copy with two days and three vessels."""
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
        CREATE TABLE dim_port (
            port_key BIGINT PRIMARY KEY,
            port_code VARCHAR NOT NULL,
            port_name VARCHAR NOT NULL,
            country_code VARCHAR NOT NULL,
            latitude DOUBLE NOT NULL,
            longitude DOUBLE NOT NULL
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
            course_over_ground FLOAT,
            transponder_class VARCHAR,
            distance_from_previous_nm DOUBLE,
            calculated_speed_knots DOUBLE,
            speed_difference_knots DOUBLE,
            is_signal_gap BOOLEAN,
            is_invalid_movement BOOLEAN,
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
            port_call_key BIGINT,
            mmsi VARCHAR,
            port_key BIGINT,
            arrival_timestamp TIMESTAMP,
            departure_timestamp TIMESTAMP,
            duration_minutes DOUBLE,
            positions_inside_port BIGINT,
            confidence_level VARCHAR,
            is_open BOOLEAN,
            destination_match_status VARCHAR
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
    con.execute(
        """
        CREATE TABLE fact_vessel_activity (
            mmsi VARCHAR,
            activity_start_timestamp TIMESTAMP,
            activity_end_timestamp TIMESTAMP,
            activity_state VARCHAR,
            duration_minutes DOUBLE
        )
        """
    )

    con.executemany(
        "INSERT INTO dim_vessel VALUES (?, ?)",
        [
            ("111111111", "ALPHA"),
            ("222222222", "BETA"),
            ("333333333", "GAMMA"),
        ],
    )
    con.executemany(
        "INSERT INTO dim_date VALUES (?, ?)",
        [(20240101, date(2024, 1, 1)), (20240102, date(2024, 1, 2))],
    )
    con.execute("INSERT INTO dim_maritime_area VALUES (1, 'Area One')")
    con.executemany(
        "INSERT INTO dim_port VALUES (?, ?, ?, ?, ?, ?)",
        [
            (10, "SGTST", "Singapore Test", "SG", 1.29, 103.85),
            (20, "MYPKG", "Port Klang Test", "MY", 3.0, 101.4),
            (30, "IDBLW", "Belawan Test", "ID", 3.78, 98.69),
            (40, "USNYC", "New York Test", "US", 40.7, -74.0),
        ],
    )
    con.executemany(
        "INSERT INTO fact_position_reports VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                "111111111",
                "2024-01-01 10:00:00",
                1.0,
                103.0,
                5.0,
                90.0,
                "A",
                1.0,
                None,
                None,
                False,
                False,
                1,
            ),
            (
                "111111111",
                "2024-01-01 11:00:00",
                1.1,
                103.1,
                6.0,
                95.0,
                "A",
                2.0,
                7.0,
                1.0,
                False,
                False,
                1,
            ),
            (
                "222222222",
                "2024-01-02 00:00:00",
                2.0,
                104.0,
                7.0,
                180.0,
                "B",
                3.0,
                6.0,
                -1.0,
                True,
                True,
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
        "INSERT INTO fact_port_calls VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                1,
                "111111111",
                10,
                "2024-01-01 12:00:00",
                "2024-01-01 14:00:00",
                120.0,
                3,
                "HIGH",
                False,
                "MATCHED",
            ),
            (
                2,
                "222222222",
                20,
                "2024-01-02 01:00:00",
                "2024-01-02 01:30:00",
                30.0,
                2,
                "MEDIUM",
                False,
                "UNMATCHED",
            ),
            (
                3,
                "111111111",
                10,
                "2024-01-02 12:00:00",
                None,
                None,
                1,
                "LOW",
                True,
                "MISSING",
            ),
        ],
    )
    con.executemany(
        "INSERT INTO fact_daily_vessel_activity VALUES (?, ?)",
        [(20240101, "111111111"), (20240102, "222222222")],
    )
    con.executemany(
        "INSERT INTO fact_vessel_activity VALUES (?, ?, ?, ?, ?)",
        [
            (
                "111111111",
                "2024-01-01 10:00:00",
                "2024-01-01 10:30:00",
                "MOVING",
                30.0,
            ),
            (
                "111111111",
                "2024-01-01 10:30:00",
                "2024-01-01 11:00:00",
                "STATIONARY",
                30.0,
            ),
            (
                "222222222",
                "2024-01-02 00:00:00",
                "2024-01-02 00:00:00",
                "MOVING",
                0.0,
            ),
        ],
    )
    con.close()
