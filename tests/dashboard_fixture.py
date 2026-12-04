"""Shared throw-away serving fixture for dashboard tests."""

from __future__ import annotations

from datetime import date

import duckdb


def create_serving_fixture(path: str) -> None:
    """Create a small serving copy with two days and three vessels."""
    con = duckdb.connect(path)
    con.execute(
        """
        CREATE TABLE dim_vessel (
            mmsi VARCHAR PRIMARY KEY,
            imo INTEGER,
            vessel_name VARCHAR,
            call_sign VARCHAR,
            vessel_type_code INTEGER,
            length_meters FLOAT,
            width_meters FLOAT,
            updated_at TIMESTAMP,
            destination VARCHAR,
            eta_resolved_at TIMESTAMP,
            draught_meters FLOAT,
            voyage_updated_at TIMESTAMP
        )
        """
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
            maritime_area_key BIGINT,
            within_port_radius BOOLEAN
        )
        """
    )
    con.execute(
        """
        CREATE TABLE dim_aid_to_navigation (
            mmsi VARCHAR PRIMARY KEY,
            name VARCHAR,
            name_extension VARCHAR,
            aton_type_code INTEGER,
            type_code INTEGER,
            epfd_fix_type INTEGER,
            latitude DOUBLE,
            longitude DOUBLE,
            position_accuracy BOOLEAN,
            length_meters FLOAT,
            width_meters FLOAT,
            off_position BOOLEAN,
            virtual_aton BOOLEAN,
            updated_at TIMESTAMP
        )
        """
    )
    con.execute(
        """
        CREATE TABLE fact_voyage_updates (
            voyage_id BIGINT,
            mmsi VARCHAR,
            reported_at TIMESTAMP,
            destination VARCHAR,
            eta_month INTEGER,
            eta_day INTEGER,
            eta_hour INTEGER,
            eta_minute INTEGER,
            eta_resolved_at TIMESTAMP,
            draught_meters FLOAT,
            imo INTEGER,
            received_at TIMESTAMP
        )
        """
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
            mmsi VARCHAR,
            position_count BIGINT,
            distance_traveled_nm DOUBLE,
            moving_minutes DOUBLE,
            stationary_minutes DOUBLE,
            slow_movement_minutes DOUBLE,
            high_speed_minutes DOUBLE,
            signal_gap_minutes DOUBLE,
            port_calls_count BIGINT,
            unique_ports_visited BIGINT,
            average_speed_knots DOUBLE,
            maximum_speed_knots DOUBLE,
            created_at TIMESTAMP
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
        "INSERT INTO dim_vessel VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                "111111111",
                9000001,
                "ALPHA",
                "ALPHA1",
                70,
                180.0,
                28.0,
                "2024-01-01 00:00:00",
                "SINGAPORE",
                "2024-01-03 06:00:00",
                10.0,
                "2024-01-02 10:00:00",
            ),
            (
                "222222222",
                9000002,
                "BETA",
                "BETA2",
                80,
                250.0,
                44.0,
                "2024-01-01 00:00:00",
                "BATAM",
                "2024-01-04 10:00:00",
                5.0,
                "2024-01-02 02:00:00",
            ),
            (
                "333333333",
                None,
                "GAMMA",
                None,
                None,
                None,
                None,
                "2024-01-01 00:00:00",
                None,
                None,
                None,
                None,
            ),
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
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
                True,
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
                True,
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
                None,
                False,
            ),
        ],
    )
    con.executemany(
        "INSERT INTO fact_voyage_updates VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                1,
                "111111111",
                "2024-01-01 08:00:00",
                "SINGAPORE",
                None,
                None,
                None,
                None,
                "2024-01-02 06:00:00",
                8.5,
                9000001,
                "2024-01-01 08:00:00",
            ),
            (
                2,
                "111111111",
                "2024-01-01 12:00:00",
                "PORT KLANG",
                None,
                None,
                None,
                None,
                "2024-01-02 18:00:00",
                9.0,
                9000001,
                "2024-01-01 12:00:00",
            ),
            (
                3,
                "111111111",
                "2024-01-02 09:00:00",
                "SINGAPORE",
                None,
                None,
                None,
                None,
                "2024-01-03 06:00:00",
                9.5,
                9000001,
                "2024-01-02 09:00:00",
            ),
            (
                4,
                "111111111",
                "2024-01-02 10:00:00",
                None,
                None,
                None,
                None,
                None,
                None,
                10.0,
                9000001,
                "2024-01-02 10:00:00",
            ),
            (
                5,
                "222222222",
                "2024-01-02 02:00:00",
                "BATAM",
                None,
                None,
                None,
                None,
                "2024-01-04 10:00:00",
                5.0,
                9000002,
                "2024-01-02 02:00:00",
            ),
        ],
    )
    con.executemany(
        "INSERT INTO dim_aid_to_navigation VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                "991234567",
                "Test Buoy A",
                None,
                1,
                1,
                1,
                1.30,
                103.80,
                True,
                None,
                None,
                False,
                False,
                "2024-01-01 00:00:00",
            ),
            (
                "991234568",
                "Test Buoy B",
                None,
                2,
                2,
                1,
                1.40,
                103.90,
                True,
                None,
                None,
                False,
                False,
                "2024-01-01 00:00:00",
            ),
            (
                "991234569",
                "Test Buoy C",
                None,
                1,
                1,
                1,
                1.50,
                104.00,
                True,
                None,
                None,
                False,
                False,
                "2024-01-01 00:00:00",
            ),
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
        "INSERT INTO fact_daily_vessel_activity VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                20240101,
                "111111111",
                2,
                12.0,
                30.0,
                20.0,
                10.0,
                5.0,
                2.0,
                1,
                1,
                5.5,
                6.0,
                "2024-01-02 00:00:00",
            ),
            (
                20240101,
                "333333333",
                1,
                0.0,
                5.0,
                0.0,
                0.0,
                0.0,
                1.0,
                0,
                0,
                0.0,
                0.0,
                "2024-01-02 00:00:00",
            ),
            (
                20240102,
                "111111111",
                1,
                0.0,
                0.0,
                15.0,
                0.0,
                0.0,
                3.0,
                1,
                1,
                0.0,
                0.0,
                "2024-01-03 00:00:00",
            ),
            (
                20240102,
                "222222222",
                1,
                3.0,
                10.0,
                0.0,
                0.0,
                0.0,
                0.0,
                0,
                0,
                7.0,
                7.0,
                "2024-01-03 00:00:00",
            ),
            (
                20240102,
                "333333333",
                1,
                2.0,
                0.0,
                0.0,
                5.0,
                0.0,
                0.0,
                0,
                0,
                0.0,
                0.0,
                "2024-01-03 00:00:00",
            ),
        ],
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
