-- ===========================================================================
-- 10_schema.sql - Silver + Gold schema (idempotent).
--
-- Medallion layout:
--   Bronze  raw_ais_stream            (created by ingest.py)
--           dead_letter_queue         (created by ingest.py)
--
--   Silver  silver_position_reports   (Class A position, message types 1/2/3)
--           silver_class_b_positions  (Class B position, message types 18/19)
--           silver_ship_static        (Class A static + voyage, message type 5)
--           silver_class_b_static     (Class B static, message type 24)
--           silver_aids_to_navigation (Aids to Navigation, message type 21)
--
--   Gold    dim_vessel                (SCD Type 1 vessel dimension, keyed by MMSI)
--           dim_aid_to_navigation     (AtoN dimension - NOT vessels, own table)
--           fact_position_reports     (high-frequency position facts)
--           fact_voyage_updates       (destination / ETA / draught change history)
--           fact_vessel_activity      (derived movement/activity segments)
--           fact_port_calls           (derived vessel visits to ports)
--
-- The Gold columns documented in ais_pipeline_specification.md are preserved
-- exactly. New columns are appended at the END of each pre-existing table so
-- that SELECT-by-name consumers keep working.
--
-- This script is idempotent and safe against an already-populated database:
--   * brand-new tables use CREATE TABLE IF NOT EXISTS
--   * new columns on pre-existing tables use ALTER TABLE ... IF NOT EXISTS,
--     appended in the SAME order in which they appear in the CREATE statement.
--     That keeps fresh builds and upgraded databases byte-for-byte identical in
--     column ordering, which matters because the load scripts insert positionally.
-- ===========================================================================

-- Watermark table: how far the transformation has consumed Bronze.
CREATE TABLE IF NOT EXISTS transform_state (
    pipeline         VARCHAR PRIMARY KEY,
    last_received_at TIMESTAMP,
    updated_at       TIMESTAMP
);

-- Surrogate key generators for the fact tables and the reference dimensions.
CREATE SEQUENCE IF NOT EXISTS seq_fact_position_reports START 1;
CREATE SEQUENCE IF NOT EXISTS seq_fact_voyage_updates   START 1;
CREATE SEQUENCE IF NOT EXISTS seq_fact_vessel_activity  START 1;
CREATE SEQUENCE IF NOT EXISTS seq_fact_port_calls       START 1;
CREATE SEQUENCE IF NOT EXISTS seq_dim_port              START 1;
CREATE SEQUENCE IF NOT EXISTS seq_dim_maritime_area     START 1;

-- ---------------------------------------------------------------------------
-- SILVER
--
-- Conventions shared by every Silver table:
--   received_at / payload_hash  identify the originating Bronze row and make the
--                               load idempotent (reprocessing is a no-op).
--   mmsi                        MetaData.MMSI, falling back to the message UserID.
--   ts_utc                      MetaData.time_utc parsed, falling back to received_at.
--   mmsi_string                 MetaData.MMSI_String preserved verbatim.
--   meta_latitude/longitude     MetaData position, i.e. as reported by the
--                               receiving station. This can differ from the
--                               position inside the AIS message, so both are kept.
--   meta_time_utc_text          the raw MetaData.time_utc string (Go time layout).
-- ---------------------------------------------------------------------------

-- One row per accepted AIS PositionReport (message types 1/2/3).
CREATE TABLE IF NOT EXISTS silver_position_reports (
    received_at              TIMESTAMP NOT NULL,
    payload_hash             VARCHAR   NOT NULL,
    mmsi                     BIGINT    NOT NULL,
    message_id               INTEGER,
    ts_utc                   TIMESTAMP NOT NULL,
    latitude                 DOUBLE    NOT NULL,
    longitude                DOUBLE    NOT NULL,
    speed_over_ground        FLOAT,
    course_over_ground       FLOAT,
    true_heading             INTEGER,
    navigational_status_code INTEGER,
    rate_of_turn             INTEGER,
    position_accuracy        BOOLEAN,
    raim                     BOOLEAN,
    ship_name                VARCHAR,
    mmsi_string              VARCHAR,
    meta_latitude            DOUBLE,
    meta_longitude           DOUBLE,
    meta_time_utc_text       VARCHAR
);

-- One row per accepted AIS ShipStaticData (message type 5).
--
-- Voyage fields (destination / draught / ETA) change repeatedly during a voyage;
-- the full history is preserved in fact_voyage_updates, while dim_vessel keeps
-- only the latest values.
--
-- AIS ETA carries month/day/hour/minute but NO year, so eta_resolved_at holds the
-- year inferred at load time - see 20_silver_load.sql.
CREATE TABLE IF NOT EXISTS silver_ship_static (
    received_at      TIMESTAMP NOT NULL,
    payload_hash     VARCHAR   NOT NULL,
    mmsi             BIGINT    NOT NULL,
    imo              INTEGER,
    vessel_name      VARCHAR,
    call_sign        VARCHAR,
    vessel_type_code INTEGER,
    dimension_a      INTEGER,
    dimension_b      INTEGER,
    dimension_c      INTEGER,
    dimension_d      INTEGER,
    draught_meters   FLOAT,
    destination      VARCHAR,
    eta_month        INTEGER,
    eta_day          INTEGER,
    eta_hour         INTEGER,
    eta_minute       INTEGER,
    eta_resolved_at  TIMESTAMP,
    mmsi_string      VARCHAR,
    meta_latitude    DOUBLE,
    meta_longitude   DOUBLE,
    meta_time_utc_text VARCHAR,
    ts_utc           TIMESTAMP
);

-- One row per accepted Class B position report.
--   message_id 18 = StandardClassBPositionReport (position only)
--   message_id 19 = ExtendedClassBPositionReport (also carries name/type/dimensions)
-- Class B transmitters have no navigational status or rate-of-turn field, so
-- those columns are simply absent here.
CREATE TABLE IF NOT EXISTS silver_class_b_positions (
    received_at        TIMESTAMP NOT NULL,
    payload_hash       VARCHAR   NOT NULL,
    mmsi               BIGINT    NOT NULL,
    message_id         INTEGER,
    ts_utc             TIMESTAMP NOT NULL,
    latitude           DOUBLE    NOT NULL,
    longitude          DOUBLE    NOT NULL,
    speed_over_ground  FLOAT,
    course_over_ground FLOAT,
    true_heading       INTEGER,
    position_accuracy  BOOLEAN,
    raim               BOOLEAN,
    ais_timestamp      INTEGER,
    assigned_mode      BOOLEAN,
    dte                BOOLEAN,
    ship_name          VARCHAR,
    vessel_type_code   INTEGER,
    dimension_a        INTEGER,
    dimension_b        INTEGER,
    dimension_c        INTEGER,
    dimension_d        INTEGER,
    mmsi_string        VARCHAR,
    meta_latitude      DOUBLE,
    meta_longitude     DOUBLE,
    meta_time_utc_text VARCHAR
);

-- One row per accepted Class B static data report (message type 24).
-- aisstream delivers ReportA and ReportB inside a SINGLE envelope rather than as
-- two separate messages, and each part carries its own `Valid` flag. ReportB is
-- frequently invalid (all-zero dimensions, empty call sign), so both flags are
-- stored and the Gold layer only trusts the parts that are valid.
CREATE TABLE IF NOT EXISTS silver_class_b_static (
    received_at        TIMESTAMP NOT NULL,
    payload_hash       VARCHAR   NOT NULL,
    mmsi               BIGINT    NOT NULL,
    message_id         INTEGER,
    part_number        BOOLEAN,
    ship_name          VARCHAR,
    report_a_valid     BOOLEAN,
    call_sign          VARCHAR,
    vessel_type_code   INTEGER,
    vendor_id_name     VARCHAR,
    vendor_id_model    INTEGER,
    vendor_id_serial   INTEGER,
    dimension_a        INTEGER,
    dimension_b        INTEGER,
    dimension_c        INTEGER,
    dimension_d        INTEGER,
    report_b_valid     BOOLEAN,
    mmsi_string        VARCHAR,
    meta_latitude      DOUBLE,
    meta_longitude     DOUBLE,
    meta_time_utc_text VARCHAR
);

-- One row per accepted Aids to Navigation report (message type 21).
--
-- NOTE: aisstream is not currently relaying message type 21 (verified across
-- ~30,000 live messages in three receiver-dense regions, both with a type-21-only
-- filter and with all 25 types subscribed). The table is defined so the pipeline
-- is ready the moment the feed starts carrying AtoN traffic.
--
-- AtoN stations are NOT vessels. They use MMSI-range identifiers (typically
-- 99xxxxxxx) and are deliberately kept out of dim_vessel / fact_position_reports
-- so vessel counts and averages stay clean.
--
-- The source model exposes three type-ish fields; all three are preserved
-- verbatim rather than guessed at:
--   aton_type_code  <- Message.AidsToNavigationReport.AtoN
--   type_code       <- Message.AidsToNavigationReport.Type
--   epfd_fix_type   <- Message.AidsToNavigationReport.Fixtype
CREATE TABLE IF NOT EXISTS silver_aids_to_navigation (
    received_at        TIMESTAMP NOT NULL,
    payload_hash       VARCHAR   NOT NULL,
    mmsi               BIGINT    NOT NULL,
    message_id         INTEGER,
    ts_utc             TIMESTAMP NOT NULL,
    latitude           DOUBLE    NOT NULL,
    longitude          DOUBLE    NOT NULL,
    name               VARCHAR,
    name_extension     VARCHAR,
    aton_type_code     INTEGER,
    type_code          INTEGER,
    epfd_fix_type      INTEGER,
    position_accuracy  BOOLEAN,
    off_position       BOOLEAN,
    virtual_aton       BOOLEAN,
    assigned_mode      BOOLEAN,
    raim               BOOLEAN,
    ais_timestamp      INTEGER,
    dimension_a        INTEGER,
    dimension_b        INTEGER,
    dimension_c        INTEGER,
    dimension_d        INTEGER,
    mmsi_string        VARCHAR,
    meta_latitude      DOUBLE,
    meta_longitude     DOUBLE,
    meta_time_utc_text VARCHAR
);

-- ---------------------------------------------------------------------------
-- GOLD (Star Schema)
-- ---------------------------------------------------------------------------

-- Vessel dimension. Slowly Changing Dimension Type 1: the newest static
-- report for an MMSI wins, older reports never overwrite newer ones.
--
-- The trailing voyage columns are the vessel's LATEST known voyage values,
-- denormalised here for fast lookups. The full change history lives in
-- fact_voyage_updates.
CREATE TABLE IF NOT EXISTS dim_vessel (
    mmsi             VARCHAR PRIMARY KEY,
    imo              INTEGER,
    vessel_name      VARCHAR,
    call_sign        VARCHAR,
    vessel_type_code INTEGER,
    length_meters    FLOAT,
    width_meters     FLOAT,
    updated_at       TIMESTAMP,
    destination      VARCHAR,
    eta_resolved_at  TIMESTAMP,
    draught_meters   FLOAT,
    voyage_updated_at TIMESTAMP
);

-- Port dimension. Type 1 reference dimension built from silver_ports.
--
-- One row per current UN/LOCODE. `port_key` is the internal surrogate key and
-- stays stable across incremental reloads; `port_code` is the natural/business
-- key. The effective_* / is_current columns follow the enrichment spec's
-- suggested schema but are Type 1 placeholders for now: effective_to is NULL
-- and is_current is TRUE. They leave room for a Type 2 upgrade later without
-- changing the key.
CREATE TABLE IF NOT EXISTS dim_port (
    port_key         BIGINT PRIMARY KEY,
    port_code        VARCHAR NOT NULL UNIQUE,
    port_name        VARCHAR,
    country_code     VARCHAR,
    zone_code        VARCHAR,
    latitude         DOUBLE NOT NULL,
    longitude        DOUBLE NOT NULL,
    source           VARCHAR NOT NULL,
    source_version   VARCHAR,
    source_loaded_at TIMESTAMP,
    effective_from   TIMESTAMP,
    effective_to     TIMESTAMP,
    is_current       BOOLEAN NOT NULL DEFAULT TRUE,
    CHECK (regexp_matches(port_code, '^[A-Z]{2}[A-Z0-9]{3}$')),
    CHECK (latitude  BETWEEN -90.0  AND 90.0),
    CHECK (longitude BETWEEN -180.0 AND 180.0)
);

-- Maritime area dimension. Type 1 reference dimension built from
-- silver_maritime_areas (Marine Regions EEZ + country union v4).
--
-- One row per source UNION feature. `maritime_area_key` is the internal
-- surrogate key and stays stable across incremental reloads; `source_area_id`
-- is the natural/business key (MRGID_EEZ, or UNION:<name> for the features
-- that have no MRGID). Geometry deliberately stays in silver_maritime_areas:
-- the point-in-polygon work (Phase 5) runs against the Silver table, while the
-- Gold serving layer only needs the analytical key and descriptive attributes.
--
-- The effective_* / is_current columns follow the same Type 1 placeholder
-- pattern as dim_port, leaving room for a future Type 2 upgrade.
CREATE TABLE IF NOT EXISTS dim_maritime_area (
    maritime_area_key BIGINT PRIMARY KEY,
    source_area_id    VARCHAR NOT NULL UNIQUE,
    area_name         VARCHAR NOT NULL,
    country_code      VARCHAR,          -- ISO 3166-1 alpha-3 (source ISO_TER1)
    territory_name    VARCHAR,
    sovereign_name    VARCHAR,
    sovereign_iso3    VARCHAR,
    pol_type          VARCHAR,
    area_km2          BIGINT,
    centroid_lat      DOUBLE,
    centroid_lon      DOUBLE,
    source            VARCHAR NOT NULL,
    source_version    VARCHAR,
    source_loaded_at  TIMESTAMP,
    effective_from    TIMESTAMP,
    effective_to      TIMESTAMP,
    is_current        BOOLEAN NOT NULL DEFAULT TRUE,
    CHECK (source_area_id <> ''),
    CHECK (centroid_lat IS NULL OR centroid_lat BETWEEN -90.0  AND 90.0),
    CHECK (centroid_lon IS NULL OR centroid_lon BETWEEN -180.0 AND 180.0),
    CHECK (area_km2 IS NULL OR area_km2 >= 0)
);

-- Date dimension (Phase 8). Generated locally for a configurable range; one
-- row per calendar day. `date_key` is YYYYMMDD, so it is human-readable and
-- stable across rebuilds. Week and day-of-week are ISO 8601: week 1 is the
-- week containing the first Thursday, Monday is day 1 and Sunday is day 7.
--
-- This dimension is deterministic: 36_date_dimension.sql regenerates it only
-- when the configured range changes (or the table is empty), so the keys never
-- drift. fact_daily_vessel_activity references date_key logically; the daily
-- quality check enforces referential integrity.
CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INTEGER PRIMARY KEY,
    date         DATE NOT NULL UNIQUE,
    year         INTEGER NOT NULL,
    quarter      INTEGER NOT NULL,
    month        INTEGER NOT NULL,
    month_name   VARCHAR NOT NULL,
    week         INTEGER NOT NULL,
    day_of_month INTEGER NOT NULL,
    day_of_week  INTEGER NOT NULL,
    day_name     VARCHAR NOT NULL,
    is_weekend   BOOLEAN NOT NULL,
    CHECK (date_key BETWEEN 10000101 AND 99991231),
    CHECK (quarter BETWEEN 1 AND 4),
    CHECK (month BETWEEN 1 AND 12),
    CHECK (week BETWEEN 1 AND 53),
    CHECK (day_of_month BETWEEN 1 AND 31),
    CHECK (day_of_week BETWEEN 1 AND 7)
);

-- Aids to Navigation dimension. Separate from dim_vessel on purpose: AtoN are
-- navigational marks, not ships. Populated from silver_aids_to_navigation.
CREATE TABLE IF NOT EXISTS dim_aid_to_navigation (
    mmsi              VARCHAR PRIMARY KEY,
    name              VARCHAR,
    name_extension    VARCHAR,
    aton_type_code    INTEGER,
    type_code         INTEGER,
    epfd_fix_type     INTEGER,
    latitude          DOUBLE,
    longitude         DOUBLE,
    position_accuracy BOOLEAN,
    length_meters     FLOAT,
    width_meters      FLOAT,
    off_position      BOOLEAN,
    virtual_aton      BOOLEAN,
    updated_at        TIMESTAMP
);

-- Position reports fact table (high-frequency time series).
--
-- `transponder_class` is 'A' (message types 1/2/3) or 'B' (types 18/19), and
-- `position_source` records the exact message type it came from. These are the
-- only columns added to the spec-defined fact table; both are appended so
-- existing named-column consumers are unaffected.
CREATE TABLE IF NOT EXISTS fact_position_reports (
    report_id                BIGINT,
    mmsi                     VARCHAR,
    timestamp_utc            TIMESTAMP,
    latitude                 DOUBLE,
    longitude                DOUBLE,
    speed_over_ground        FLOAT,
    course_over_ground       FLOAT,
    true_heading             INTEGER,
    navigational_status_code INTEGER,
    transponder_class        VARCHAR,
    position_source          VARCHAR,
    previous_timestamp_utc    TIMESTAMP,
    previous_latitude         DOUBLE,
    previous_longitude        DOUBLE,
    elapsed_seconds           DOUBLE,
    distance_from_previous_nm DOUBLE,
    calculated_speed_knots    DOUBLE,
    speed_difference_knots    DOUBLE,
    course_change_degrees     DOUBLE,
    is_signal_gap             BOOLEAN,
    is_invalid_movement       BOOLEAN,
    maritime_area_key         BIGINT,
    port_key                  BIGINT,
    distance_to_port_nm       DOUBLE,
    within_port_radius        BOOLEAN,
    FOREIGN KEY (mmsi) REFERENCES dim_vessel(mmsi)
);

-- Voyage update history: one row each time a vessel's destination, ETA or
-- draught actually changes. Unchanged repeat reports add nothing, so this stays
-- a compact event log rather than a copy of every type-5 broadcast.
--
-- Populated from silver_ship_static. The foreign key means the vessel must
-- already exist in dim_vessel (step 1/2 of 30_gold_load.sql) before its voyage
-- rows are written.
CREATE TABLE IF NOT EXISTS fact_voyage_updates (
    voyage_id       BIGINT,
    mmsi            VARCHAR,
    reported_at     TIMESTAMP,
    destination     VARCHAR,
    eta_month       INTEGER,
    eta_day         INTEGER,
    eta_hour        INTEGER,
    eta_minute      INTEGER,
    eta_resolved_at TIMESTAMP,
    draught_meters  FLOAT,
    imo             INTEGER,
    received_at     TIMESTAMP,
    FOREIGN KEY (mmsi) REFERENCES dim_vessel(mmsi)
);

-- Vessel activity segments (Phase 6). One row is a consecutive run of AIS
-- observations for one vessel with the same derived activity state. This is a
-- derived fact, not a copy of an observation: the segment's metrics summarise
-- the period, and the source positions remain in fact_position_reports.
--
-- `activity_state` is one of STATIONARY, SLOW_MOVEMENT, MOVING, HIGH_SPEED,
-- SIGNAL_GAP or UNKNOWN. A signal-gap observation starts its own segment, so
-- no segment ever spans an unreported period.
--
-- `distance_nm` covers movement BETWEEN the segment's first and last
-- observation; the jump into the segment (from the previous segment) is not
-- attributed to it. `average_speed_knots` is distance / duration and is NULL
-- for a single-observation segment. `max_speed_knots` is the highest reported
-- speed_over_ground in the segment.
CREATE TABLE IF NOT EXISTS fact_vessel_activity (
    activity_id              BIGINT,
    mmsi                     VARCHAR,
    activity_start_timestamp TIMESTAMP,
    activity_end_timestamp   TIMESTAMP,
    activity_state           VARCHAR,
    start_latitude           DOUBLE,
    start_longitude          DOUBLE,
    end_latitude             DOUBLE,
    end_longitude            DOUBLE,
    duration_minutes         DOUBLE,
    distance_nm              DOUBLE,
    average_speed_knots      DOUBLE,
    max_speed_knots          DOUBLE,
    position_count           BIGINT,
    signal_gap_count         BIGINT,
    FOREIGN KEY (mmsi) REFERENCES dim_vessel(mmsi)
);

-- Port calls (Phase 7). One row is one inferred vessel visit to one port,
-- derived from a continuous run of position observations inside the
-- configurable port detection radius. This is a derived fact: the source
-- positions remain in fact_position_reports.
--
-- `arrival_timestamp` is the first observation inside the radius and
-- `departure_timestamp` is the last one. For a call that is still in progress
-- at the end of the data (`is_open = TRUE`) the departure columns hold the
-- last known position inside the radius, not an observed crossing.
--
-- `port_key` is a LOGICAL reference to dim_port.port_key: the reference
-- dimension can drop a port on reload, and Phase 5 established the same
-- logical-reference pattern for maritime_area_key. The quality check enforces
-- referential integrity instead of a database constraint.
--
-- `destination_match_status` records whether the vessel's reported destination
-- at arrival named the detected port. It is evidence for analysts; it never
-- overrides the spatial detection.
CREATE TABLE IF NOT EXISTS fact_port_calls (
    port_call_key               BIGINT,
    mmsi                        VARCHAR,
    port_key                    BIGINT,
    arrival_timestamp           TIMESTAMP,
    departure_timestamp         TIMESTAMP,
    duration_minutes            DOUBLE,
    arrival_latitude            DOUBLE,
    arrival_longitude           DOUBLE,
    departure_latitude          DOUBLE,
    departure_longitude         DOUBLE,
    minimum_distance_to_port_nm DOUBLE,
    positions_inside_port       BIGINT,
    average_speed_knots         DOUBLE,
    maximum_speed_knots         DOUBLE,
    detection_method            VARCHAR,
    confidence_level            VARCHAR,
    is_open                     BOOLEAN,
    destination_match_status    VARCHAR,
    created_at                  TIMESTAMP,
    CHECK (confidence_level IN ('HIGH', 'MEDIUM', 'LOW')),
    CHECK (detection_method = 'RADIUS_DWELL'),
    CHECK (is_open IS NOT NULL),
    CHECK (duration_minutes IS NULL OR duration_minutes >= 0),
    CHECK (positions_inside_port IS NULL OR positions_inside_port >= 1),
    FOREIGN KEY (mmsi) REFERENCES dim_vessel(mmsi)
);

-- Daily vessel activity (Phase 8). Grain: one row per (UTC date, vessel).
--
-- This is the compact dashboard layer. It aggregates the high-frequency
-- position facts, the Phase 6 activity segments and the Phase 7 port calls:
--
--   position_count            positions observed on that UTC date
--   distance_traveled_nm      within-day movement; the cross-midnight leg into
--                             the day's first observation is not attributed
--   moving_minutes            Phase 6 MOVING time, prorated by date
--   stationary_minutes        Phase 6 STATIONARY time, prorated by date
--   slow_movement_minutes     Phase 6 SLOW_MOVEMENT time, prorated by date
--   high_speed_minutes        Phase 6 HIGH_SPEED time, prorated by date
--   signal_gap_minutes        unreported time from Phase 4 signal gaps,
--                             prorated by date
--   port_calls_count          Phase 7 calls whose ARRIVAL falls on that date
--   unique_ports_visited      distinct ports among those calls
--   average/maximum_speed     reported speed_over_ground on that date
--
-- A row exists only for a vessel-day with at least one position fact. A
-- late-arriving position rebuilds every daily row of that vessel, because it
-- can change any day's distance, activity or call boundaries.
--
-- `date_key` is a logical reference to dim_date.date_key (validated, not a
-- database FK), consistent with the other reference keys.
CREATE TABLE IF NOT EXISTS fact_daily_vessel_activity (
    date_key              INTEGER,
    mmsi                  VARCHAR,
    position_count        BIGINT,
    distance_traveled_nm  DOUBLE,
    moving_minutes        DOUBLE,
    stationary_minutes    DOUBLE,
    slow_movement_minutes DOUBLE,
    high_speed_minutes    DOUBLE,
    signal_gap_minutes    DOUBLE,
    port_calls_count      BIGINT,
    unique_ports_visited  BIGINT,
    average_speed_knots   DOUBLE,
    maximum_speed_knots   DOUBLE,
    created_at            TIMESTAMP,
    CHECK (position_count IS NULL OR position_count >= 1),
    CHECK (distance_traveled_nm IS NULL OR distance_traveled_nm >= 0),
    CHECK (moving_minutes IS NULL OR moving_minutes >= 0),
    CHECK (stationary_minutes IS NULL OR stationary_minutes >= 0),
    CHECK (slow_movement_minutes IS NULL OR slow_movement_minutes >= 0),
    CHECK (high_speed_minutes IS NULL OR high_speed_minutes >= 0),
    CHECK (signal_gap_minutes IS NULL OR signal_gap_minutes >= 0),
    CHECK (port_calls_count IS NULL OR port_calls_count >= 0),
    CHECK (unique_ports_visited IS NULL OR unique_ports_visited >= 0),
    CHECK (
        unique_ports_visited IS NULL
        OR port_calls_count IS NULL
        OR unique_ports_visited <= port_calls_count
    ),
    CHECK (average_speed_knots IS NULL OR average_speed_knots >= 0),
    CHECK (maximum_speed_knots IS NULL OR maximum_speed_knots >= 0),
    CHECK (
        average_speed_knots IS NULL
        OR maximum_speed_knots IS NULL
        OR average_speed_knots <= maximum_speed_knots + 1e-9
    ),
    FOREIGN KEY (mmsi) REFERENCES dim_vessel(mmsi)
);

-- ---------------------------------------------------------------------------
-- IN-PLACE UPGRADES for databases created before this schema revision.
--
-- CREATE TABLE IF NOT EXISTS does not touch an existing table, so the columns
-- added above have to be applied explicitly. The order here must match the
-- order they appear in the CREATE statements, so that a migrated database has
-- the same column order as a freshly created one (the load scripts insert
-- positionally).
-- ---------------------------------------------------------------------------

ALTER TABLE silver_position_reports ADD COLUMN IF NOT EXISTS mmsi_string        VARCHAR;
ALTER TABLE silver_position_reports ADD COLUMN IF NOT EXISTS meta_latitude      DOUBLE;
ALTER TABLE silver_position_reports ADD COLUMN IF NOT EXISTS meta_longitude     DOUBLE;
ALTER TABLE silver_position_reports ADD COLUMN IF NOT EXISTS meta_time_utc_text VARCHAR;

ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS eta_month          INTEGER;
ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS eta_day            INTEGER;
ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS eta_hour           INTEGER;
ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS eta_minute         INTEGER;
ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS eta_resolved_at    TIMESTAMP;
ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS mmsi_string        VARCHAR;
ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS meta_latitude      DOUBLE;
ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS meta_longitude     DOUBLE;
ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS meta_time_utc_text VARCHAR;
ALTER TABLE silver_ship_static ADD COLUMN IF NOT EXISTS ts_utc             TIMESTAMP;

ALTER TABLE dim_vessel ADD COLUMN IF NOT EXISTS destination       VARCHAR;
ALTER TABLE dim_vessel ADD COLUMN IF NOT EXISTS eta_resolved_at   TIMESTAMP;
ALTER TABLE dim_vessel ADD COLUMN IF NOT EXISTS draught_meters    FLOAT;
ALTER TABLE dim_vessel ADD COLUMN IF NOT EXISTS voyage_updated_at TIMESTAMP;

ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS transponder_class        VARCHAR;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS position_source          VARCHAR;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS previous_timestamp_utc    TIMESTAMP;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS previous_latitude         DOUBLE;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS previous_longitude        DOUBLE;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS elapsed_seconds           DOUBLE;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS distance_from_previous_nm DOUBLE;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS calculated_speed_knots    DOUBLE;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS speed_difference_knots    DOUBLE;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS course_change_degrees     DOUBLE;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS is_signal_gap             BOOLEAN;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS is_invalid_movement       BOOLEAN;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS maritime_area_key         BIGINT;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS port_key                  BIGINT;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS distance_to_port_nm       DOUBLE;
ALTER TABLE fact_position_reports ADD COLUMN IF NOT EXISTS within_port_radius        BOOLEAN;
