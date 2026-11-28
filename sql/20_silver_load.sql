-- ===========================================================================
-- 20_silver_load.sql - Bronze -> Silver.
--
-- Reads the window [_run.from_ts, _run.to_ts] of raw_ais_stream (the caller
-- creates the `_run` table) and appends typed, validated rows for every
-- subscribed message type:
--
--   PositionReport                  -> silver_position_reports   (Class A)
--   StandardClassBPositionReport    -> silver_class_b_positions  (Class B)
--   ExtendedClassBPositionReport    -> silver_class_b_positions  (Class B)
--   ShipStaticData                  -> silver_ship_static
--   StaticDataReport                -> silver_class_b_static     (Class B static)
--   AidsToNavigationReport          -> silver_aids_to_navigation
--
-- Idempotency: every Silver row carries (received_at, payload_hash) copied
-- from the Bronze row it came from. Inserts are guarded by an anti-join so
-- re-processing the watermark boundary cannot create duplicates.
--
-- VALIDATION
--   * AIS "not available" coordinates (91.0 latitude / 181.0 longitude) are
--     dropped, so the analytical tables only hold usable positions.
--   * Physical-quantity sentinels are nulled rather than stored as if real:
--         SpeedOverGround   >= 102.2 kn   (raw 1023 = not available)
--         CourseOverGround  >= 360.0 deg  (raw 3600 = not available)
--         TrueHeading       outside 0..359 (511 = not available)
--         RateOfTurn        = -128         (not available)
--         Draught           = 0            (not available)
--     NavigationalStatus is left exactly as reported: 15 ("undefined") is a
--     meaningful AIS category, not a missing measurement.
--   * AIS ETA carries month/day/hour/minute but NO year. eta_resolved_at holds
--     the year inferred from the report time - see the ship-static block.
--   * Class B static data (type 24) arrives as a single envelope containing
--     ReportA and ReportB, each with its own `Valid` flag. Fields from a part
--     that reports itself invalid are discarded, because a typical invalid
--     ReportB is all zeros / empty strings rather than absent.
--   * AtoN names use '@' as the "not available" padding character, so a name
--     consisting only of '@' (or blank) is stored as NULL.
--
-- Every INSERT names its target columns explicitly, so the load stays valid as
-- the Silver schema grows.
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- Position reports (Class A, message types 1/2/3)
-- ---------------------------------------------------------------------------
INSERT INTO silver_position_reports
    (received_at, payload_hash, mmsi, message_id, ts_utc, latitude, longitude,
     speed_over_ground, course_over_ground, true_heading, navigational_status_code,
     rate_of_turn, position_accuracy, raim, ship_name,
     mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text)
WITH windowed AS (
    SELECT
        b.received_at                                        AS received_at,
        md5(b.raw_json::VARCHAR)                             AS payload_hash,
        TRY_CAST(b.raw_json->>'$.MetaData.MMSI'              AS BIGINT)  AS meta_mmsi,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.UserID'          AS BIGINT)  AS user_id,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.MessageID'       AS INTEGER) AS message_id,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.Latitude'        AS DOUBLE)  AS latitude,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.Longitude'       AS DOUBLE)  AS longitude,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.Sog'             AS DOUBLE)  AS raw_sog,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.Cog'             AS DOUBLE)  AS raw_cog,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.TrueHeading'     AS INTEGER) AS raw_true_heading,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.NavigationalStatus' AS INTEGER) AS navigational_status_code,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.RateOfTurn'      AS INTEGER) AS raw_rate_of_turn,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.PositionAccuracy' AS BOOLEAN) AS position_accuracy,
        TRY_CAST(b.raw_json->>'$.Message.PositionReport.Raim'            AS BOOLEAN) AS raim,
        NULLIF(TRIM(b.raw_json->>'$.MetaData.ShipName'), '') AS ship_name,
        -- MetaData auxiliary fields, preserved verbatim (see schema comments).
        -- MMSI_String is sometimes a JSON number and sometimes a string, so it
        -- is taken as text rather than cast.
        NULLIF(b.raw_json->>'$.MetaData.MMSI_String', '')    AS mmsi_string,
        TRY_CAST(b.raw_json->>'$.MetaData.latitude'          AS DOUBLE) AS meta_latitude,
        TRY_CAST(b.raw_json->>'$.MetaData.longitude'         AS DOUBLE) AS meta_longitude,
        NULLIF(b.raw_json->>'$.MetaData.time_utc', '')       AS meta_time_utc_text,
        -- MetaData.time_utc arrives in Go's time.String() layout, e.g.
        -- "2024-05-20 09:21:31.781972101 +0000 UTC". We only trust the
        -- leading second-precision stamp; anything else is ignored.
        TRY_CAST(
            regexp_extract(
                b.raw_json->>'$.MetaData.time_utc',
                '^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}',
                0
            ) AS TIMESTAMP
        ) AS parsed_ts
    FROM raw_ais_stream b
    WHERE b.message_type = 'PositionReport'
      AND b.received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
      AND NOT EXISTS (
            SELECT 1
            FROM silver_position_reports s
            WHERE s.received_at >= (SELECT from_ts FROM _run)
              AND s.received_at  = b.received_at
              AND s.payload_hash = md5(b.raw_json::VARCHAR)
      )
)
SELECT
    received_at,
    payload_hash,
    COALESCE(meta_mmsi, user_id)   AS mmsi,
    message_id,
    COALESCE(parsed_ts, received_at) AS ts_utc,
    latitude,
    longitude,
    CASE WHEN raw_sog >= 0 AND raw_sog < 102.2 THEN CAST(raw_sog AS FLOAT) END AS speed_over_ground,
    CASE WHEN raw_cog >= 0 AND raw_cog < 360.0 THEN CAST(raw_cog AS FLOAT) END AS course_over_ground,
    CASE WHEN raw_true_heading BETWEEN 0 AND 359 THEN raw_true_heading END     AS true_heading,
    navigational_status_code,
    CASE WHEN raw_rate_of_turn = -128 THEN NULL ELSE raw_rate_of_turn END      AS rate_of_turn,
    position_accuracy,
    raim,
    ship_name,
    mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text
FROM windowed
WHERE COALESCE(meta_mmsi, user_id) IS NOT NULL
  AND latitude  IS NOT NULL AND latitude  BETWEEN -90.0  AND 90.0
  AND longitude IS NOT NULL AND longitude BETWEEN -180.0 AND 180.0;

-- ---------------------------------------------------------------------------
-- Position reports (Class B, message types 18 and 19)
--
-- Type 18 carries position only; type 19 additionally carries the vessel name,
-- ship type and dimensions, so those columns are COALESCEd across both shapes
-- and simply stay NULL for type 18.
-- ---------------------------------------------------------------------------
INSERT INTO silver_class_b_positions
    (received_at, payload_hash, mmsi, message_id, ts_utc, latitude, longitude,
     speed_over_ground, course_over_ground, true_heading, position_accuracy, raim,
     ais_timestamp, assigned_mode, dte, ship_name, vessel_type_code,
     dimension_a, dimension_b, dimension_c, dimension_d,
     mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text)
WITH windowed AS (
    SELECT
        b.received_at                                    AS received_at,
        md5(b.raw_json::VARCHAR)                         AS payload_hash,
        COALESCE(
            TRY_CAST(b.raw_json->>'$.MetaData.MMSI'      AS BIGINT),
            TRY_CAST(b.raw_json->>'$.Message.StandardClassBPositionReport.UserID' AS BIGINT),
            TRY_CAST(b.raw_json->>'$.Message.ExtendedClassBPositionReport.UserID' AS BIGINT)
        ) AS mmsi,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.MessageID',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.MessageID') AS INTEGER) AS message_id,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.Latitude',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.Latitude') AS DOUBLE) AS latitude,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.Longitude',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.Longitude') AS DOUBLE) AS longitude,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.Sog',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.Sog') AS DOUBLE) AS raw_sog,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.Cog',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.Cog') AS DOUBLE) AS raw_cog,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.TrueHeading',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.TrueHeading') AS INTEGER) AS raw_true_heading,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.PositionAccuracy',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.PositionAccuracy') AS BOOLEAN) AS position_accuracy,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.Raim',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.Raim') AS BOOLEAN) AS raim,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.Timestamp',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.Timestamp') AS INTEGER) AS ais_timestamp,
        TRY_CAST(COALESCE(
            b.raw_json->>'$.Message.StandardClassBPositionReport.AssignedMode',
            b.raw_json->>'$.Message.ExtendedClassBPositionReport.AssignedMode') AS BOOLEAN) AS assigned_mode,
        -- Type-19-only enrichment.
        TRY_CAST(b.raw_json->>'$.Message.ExtendedClassBPositionReport.Dte'  AS BOOLEAN) AS dte,
        -- Type 19 carries the vessel name in the message; type 18 does not, so
        -- fall back to the receiver-supplied MetaData.ShipName.
        COALESCE(
            NULLIF(TRIM(b.raw_json->>'$.Message.ExtendedClassBPositionReport.Name'), ''),
            NULLIF(TRIM(b.raw_json->>'$.MetaData.ShipName'), '')
        ) AS ship_name,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.ExtendedClassBPositionReport.Type' AS INTEGER), 0) AS vessel_type_code,
        TRY_CAST(b.raw_json->>'$.Message.ExtendedClassBPositionReport.Dimension.A' AS INTEGER) AS dimension_a,
        TRY_CAST(b.raw_json->>'$.Message.ExtendedClassBPositionReport.Dimension.B' AS INTEGER) AS dimension_b,
        TRY_CAST(b.raw_json->>'$.Message.ExtendedClassBPositionReport.Dimension.C' AS INTEGER) AS dimension_c,
        TRY_CAST(b.raw_json->>'$.Message.ExtendedClassBPositionReport.Dimension.D' AS INTEGER) AS dimension_d,
        NULLIF(b.raw_json->>'$.MetaData.MMSI_String', '')  AS mmsi_string,
        TRY_CAST(b.raw_json->>'$.MetaData.latitude'  AS DOUBLE) AS meta_latitude,
        TRY_CAST(b.raw_json->>'$.MetaData.longitude' AS DOUBLE) AS meta_longitude,
        NULLIF(b.raw_json->>'$.MetaData.time_utc', '')     AS meta_time_utc_text,
        TRY_CAST(
            regexp_extract(b.raw_json->>'$.MetaData.time_utc',
                           '^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', 0) AS TIMESTAMP
        ) AS parsed_ts
    FROM raw_ais_stream b
    WHERE b.message_type IN ('StandardClassBPositionReport', 'ExtendedClassBPositionReport')
      AND b.received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
      AND NOT EXISTS (
            SELECT 1
            FROM silver_class_b_positions s
            WHERE s.received_at >= (SELECT from_ts FROM _run)
              AND s.received_at  = b.received_at
              AND s.payload_hash = md5(b.raw_json::VARCHAR)
      )
)
SELECT
    received_at,
    payload_hash,
    mmsi,
    message_id,
    COALESCE(parsed_ts, received_at) AS ts_utc,
    latitude,
    longitude,
    CASE WHEN raw_sog >= 0 AND raw_sog < 102.2 THEN CAST(raw_sog AS FLOAT) END AS speed_over_ground,
    CASE WHEN raw_cog >= 0 AND raw_cog < 360.0 THEN CAST(raw_cog AS FLOAT) END AS course_over_ground,
    CASE WHEN raw_true_heading BETWEEN 0 AND 359 THEN raw_true_heading END     AS true_heading,
    position_accuracy,
    raim,
    ais_timestamp,
    assigned_mode,
    dte,
    ship_name,
    vessel_type_code,
    dimension_a, dimension_b, dimension_c, dimension_d,
    mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text
FROM windowed
WHERE mmsi IS NOT NULL
  AND latitude  IS NOT NULL AND latitude  BETWEEN -90.0  AND 90.0
  AND longitude IS NOT NULL AND longitude BETWEEN -180.0 AND 180.0;

-- ---------------------------------------------------------------------------
-- Vessel static / voyage data (message type 5)
--
-- ETA has no year field, so eta_resolved_at is inferred:
--   1. build the same-year and the next-year candidate from the ETA parts,
--      using TRY_CAST so an impossible date (e.g. 30 February) yields NULL
--      instead of aborting the load;
--   2. keep the same-year candidate when it is not more than 183 days in the
--      past relative to the report, otherwise roll forward a year.
-- A report in, say, October carrying an ETA of 5 January therefore resolves to
-- the following January, while an ETA later the same year is left alone.
-- ---------------------------------------------------------------------------
INSERT INTO silver_ship_static
    (received_at, payload_hash, mmsi, imo, vessel_name, call_sign, vessel_type_code,
     dimension_a, dimension_b, dimension_c, dimension_d, draught_meters, destination,
     eta_month, eta_day, eta_hour, eta_minute, eta_resolved_at,
     mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text, ts_utc)
WITH windowed AS (
    SELECT
        b.received_at                                        AS received_at,
        md5(b.raw_json::VARCHAR)                             AS payload_hash,
        COALESCE(
            TRY_CAST(b.raw_json->>'$.MetaData.MMSI'                      AS BIGINT),
            TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.UserID'      AS BIGINT)
        ) AS mmsi,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.ImoNumber'            AS INTEGER), 0) AS imo,
        NULLIF(TRIM(b.raw_json->>'$.Message.ShipStaticData.Name'), '')               AS vessel_name,
        NULLIF(TRIM(b.raw_json->>'$.Message.ShipStaticData.CallSign'), '')           AS call_sign,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Type' AS INTEGER), 0) AS vessel_type_code,
        TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Dimension.A'                 AS INTEGER) AS dimension_a,
        TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Dimension.B'                 AS INTEGER) AS dimension_b,
        TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Dimension.C'                 AS INTEGER) AS dimension_c,
        TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Dimension.D'                 AS INTEGER) AS dimension_d,
        -- A draught of 0 means "not available".
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.MaximumStaticDraught' AS FLOAT), 0) AS draught_meters,
        NULLIF(TRIM(b.raw_json->>'$.Message.ShipStaticData.Destination'), '')        AS destination,
        -- ETA parts, each NULLed when outside its valid range (0 month/day and
        -- 24 hour / 60 minute all mean "not available").
        CASE WHEN TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Eta.Month'  AS INTEGER) BETWEEN 1 AND 12
             THEN TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Eta.Month'  AS INTEGER) END AS eta_month,
        CASE WHEN TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Eta.Day'    AS INTEGER) BETWEEN 1 AND 31
             THEN TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Eta.Day'    AS INTEGER) END AS eta_day,
        CASE WHEN TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Eta.Hour'   AS INTEGER) BETWEEN 0 AND 23
             THEN TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Eta.Hour'   AS INTEGER) END AS eta_hour,
        CASE WHEN TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Eta.Minute' AS INTEGER) BETWEEN 0 AND 59
             THEN TRY_CAST(b.raw_json->>'$.Message.ShipStaticData.Eta.Minute' AS INTEGER) END AS eta_minute,
        NULLIF(b.raw_json->>'$.MetaData.MMSI_String', '')    AS mmsi_string,
        TRY_CAST(b.raw_json->>'$.MetaData.latitude'  AS DOUBLE) AS meta_latitude,
        TRY_CAST(b.raw_json->>'$.MetaData.longitude' AS DOUBLE) AS meta_longitude,
        NULLIF(b.raw_json->>'$.MetaData.time_utc', '')       AS meta_time_utc_text,
        TRY_CAST(
            regexp_extract(b.raw_json->>'$.MetaData.time_utc',
                           '^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', 0) AS TIMESTAMP
        ) AS parsed_ts
    FROM raw_ais_stream b
    WHERE b.message_type = 'ShipStaticData'
      AND b.received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
      AND NOT EXISTS (
            SELECT 1
            FROM silver_ship_static s
            WHERE s.received_at >= (SELECT from_ts FROM _run)
              AND s.received_at  = b.received_at
              AND s.payload_hash = md5(b.raw_json::VARCHAR)
      )
),
stamped AS (
    SELECT
        *,
        COALESCE(parsed_ts, received_at) AS ts_utc
    FROM windowed
),
resolved AS (
    SELECT
        *,
        CASE WHEN eta_month IS NOT NULL AND eta_day IS NOT NULL
                  AND eta_hour IS NOT NULL AND eta_minute IS NOT NULL
             THEN TRY_CAST(printf('%04d-%02d-%02d %02d:%02d:00',
                                  year(ts_utc), eta_month, eta_day, eta_hour, eta_minute)
                           AS TIMESTAMP)
        END AS eta_this_year,
        CASE WHEN eta_month IS NOT NULL AND eta_day IS NOT NULL
                  AND eta_hour IS NOT NULL AND eta_minute IS NOT NULL
             THEN TRY_CAST(printf('%04d-%02d-%02d %02d:%02d:00',
                                  year(ts_utc) + 1, eta_month, eta_day, eta_hour, eta_minute)
                           AS TIMESTAMP)
        END AS eta_next_year
    FROM stamped
)
SELECT
    received_at,
    payload_hash,
    mmsi,
    imo,
    vessel_name,
    call_sign,
    vessel_type_code,
    dimension_a, dimension_b, dimension_c, dimension_d,
    draught_meters,
    destination,
    eta_month, eta_day, eta_hour, eta_minute,
    CASE
        WHEN eta_this_year IS NOT NULL AND eta_this_year >= ts_utc - INTERVAL 183 DAY
            THEN eta_this_year
        ELSE eta_next_year
    END AS eta_resolved_at,
    mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text,
    ts_utc
FROM resolved
WHERE mmsi IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Class B static data (message type 24)
--
-- REPORT FRAGMENTS: in raw AIS, type 24 is one message carrying either part A
-- (the name) or part B (call sign, ship type, dimensions). aisstream combines
-- both into a single envelope, each part flagged with its own `Valid`.
--
-- Because an invalid part is typically present-but-zeroed rather than absent,
-- values are only taken from a part that is either valid or has no explicit
-- validity flag. The raw flags are still stored.
-- ---------------------------------------------------------------------------
INSERT INTO silver_class_b_static
    (received_at, payload_hash, mmsi, message_id, part_number,
     ship_name, report_a_valid,
     call_sign, vessel_type_code, vendor_id_name, vendor_id_model, vendor_id_serial,
     dimension_a, dimension_b, dimension_c, dimension_d, report_b_valid,
     mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text)
WITH windowed AS (
    SELECT
        b.received_at                                AS received_at,
        md5(b.raw_json::VARCHAR)                     AS payload_hash,
        COALESCE(
            TRY_CAST(b.raw_json->>'$.MetaData.MMSI'  AS BIGINT),
            TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.UserID' AS BIGINT)
        ) AS mmsi,
        TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.MessageID' AS INTEGER)  AS message_id,
        TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.PartNumber' AS BOOLEAN) AS part_number,
        TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportA.Valid' AS BOOLEAN) AS report_a_valid,
        TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportB.Valid' AS BOOLEAN) AS report_b_valid,
        -- Raw values; gating happens in the final SELECT.
        NULLIF(TRIM(b.raw_json->>'$.Message.StaticDataReport.ReportA.Name'), '')  AS raw_name,
        NULLIF(TRIM(b.raw_json->>'$.Message.StaticDataReport.ReportB.CallSign'), '') AS raw_call_sign,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportB.ShipType' AS INTEGER), 0) AS raw_ship_type,
        NULLIF(TRIM(b.raw_json->>'$.Message.StaticDataReport.ReportB.VendorIDName'), '') AS raw_vendor_name,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportB.VenderIDModel'  AS INTEGER), 0) AS raw_vendor_model,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportB.VenderIDSerial' AS INTEGER), 0) AS raw_vendor_serial,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportB.Dimension.A' AS INTEGER), 0) AS raw_dim_a,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportB.Dimension.B' AS INTEGER), 0) AS raw_dim_b,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportB.Dimension.C' AS INTEGER), 0) AS raw_dim_c,
        NULLIF(TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportB.Dimension.D' AS INTEGER), 0) AS raw_dim_d,
        COALESCE(TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportA.Valid' AS BOOLEAN), TRUE) AS report_a_ok,
        COALESCE(TRY_CAST(b.raw_json->>'$.Message.StaticDataReport.ReportB.Valid' AS BOOLEAN), TRUE) AS report_b_ok,
        NULLIF(b.raw_json->>'$.MetaData.MMSI_String', '')  AS mmsi_string,
        TRY_CAST(b.raw_json->>'$.MetaData.latitude'  AS DOUBLE) AS meta_latitude,
        TRY_CAST(b.raw_json->>'$.MetaData.longitude' AS DOUBLE) AS meta_longitude,
        NULLIF(b.raw_json->>'$.MetaData.time_utc', '')     AS meta_time_utc_text
    FROM raw_ais_stream b
    WHERE b.message_type = 'StaticDataReport'
      AND b.received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
      AND NOT EXISTS (
            SELECT 1
            FROM silver_class_b_static s
            WHERE s.received_at >= (SELECT from_ts FROM _run)
              AND s.received_at  = b.received_at
              AND s.payload_hash = md5(b.raw_json::VARCHAR)
      )
)
SELECT
    received_at,
    payload_hash,
    mmsi,
    message_id,
    part_number,
    CASE WHEN report_a_ok THEN raw_name END          AS ship_name,
    report_a_valid,
    CASE WHEN report_b_ok THEN raw_call_sign    END  AS call_sign,
    CASE WHEN report_b_ok THEN raw_ship_type    END  AS vessel_type_code,
    CASE WHEN report_b_ok THEN raw_vendor_name  END  AS vendor_id_name,
    CASE WHEN report_b_ok THEN raw_vendor_model END  AS vendor_id_model,
    CASE WHEN report_b_ok THEN raw_vendor_serial END AS vendor_id_serial,
    CASE WHEN report_b_ok THEN raw_dim_a END         AS dimension_a,
    CASE WHEN report_b_ok THEN raw_dim_b END         AS dimension_b,
    CASE WHEN report_b_ok THEN raw_dim_c END         AS dimension_c,
    CASE WHEN report_b_ok THEN raw_dim_d END         AS dimension_d,
    report_b_valid,
    mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text
FROM windowed
WHERE mmsi IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Aids to Navigation (message type 21)
--
-- aisstream is not currently relaying this type (see schema notes), so in
-- practice this block inserts nothing. It is written to the same contract as
-- the others so the pipeline is ready if the feed starts carrying AtoN traffic.
--
-- The source model exposes three separate type-ish fields; all three are
-- preserved verbatim rather than guessed at.
-- ---------------------------------------------------------------------------
INSERT INTO silver_aids_to_navigation
    (received_at, payload_hash, mmsi, message_id, ts_utc, latitude, longitude,
     name, name_extension, aton_type_code, type_code, epfd_fix_type,
     position_accuracy, off_position, virtual_aton, assigned_mode, raim, ais_timestamp,
     dimension_a, dimension_b, dimension_c, dimension_d,
     mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text)
WITH windowed AS (
    SELECT
        b.received_at                                   AS received_at,
        md5(b.raw_json::VARCHAR)                        AS payload_hash,
        COALESCE(
            TRY_CAST(b.raw_json->>'$.MetaData.MMSI'     AS BIGINT),
            TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.UserID' AS BIGINT)
        ) AS mmsi,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.MessageID' AS INTEGER) AS message_id,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Latitude'  AS DOUBLE)  AS latitude,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Longitude' AS DOUBLE)  AS longitude,
        -- '@' is the AIS padding character for "not available"; a name made up
        -- entirely of '@' (or blank) is stored as NULL.
        CASE WHEN REPLACE(TRIM(b.raw_json->>'$.Message.AidsToNavigationReport.Name'), '@', '') = ''
             THEN NULL ELSE TRIM(b.raw_json->>'$.Message.AidsToNavigationReport.Name') END AS name,
        CASE WHEN REPLACE(TRIM(b.raw_json->>'$.Message.AidsToNavigationReport.NameExtension'), '@', '') = ''
             THEN NULL ELSE TRIM(b.raw_json->>'$.Message.AidsToNavigationReport.NameExtension') END AS name_extension,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.AtoN'     AS INTEGER) AS aton_type_code,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Type'     AS INTEGER) AS type_code,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Fixtype'  AS INTEGER) AS epfd_fix_type,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.PositionAccuracy' AS BOOLEAN) AS position_accuracy,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.OffPosition'  AS BOOLEAN) AS off_position,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.VirtualAtoN'  AS BOOLEAN) AS virtual_aton,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.AssignedMode' AS BOOLEAN) AS assigned_mode,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Raim'         AS BOOLEAN) AS raim,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Timestamp'    AS INTEGER) AS ais_timestamp,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Dimension.A' AS INTEGER) AS dimension_a,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Dimension.B' AS INTEGER) AS dimension_b,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Dimension.C' AS INTEGER) AS dimension_c,
        TRY_CAST(b.raw_json->>'$.Message.AidsToNavigationReport.Dimension.D' AS INTEGER) AS dimension_d,
        NULLIF(b.raw_json->>'$.MetaData.MMSI_String', '')  AS mmsi_string,
        TRY_CAST(b.raw_json->>'$.MetaData.latitude'  AS DOUBLE) AS meta_latitude,
        TRY_CAST(b.raw_json->>'$.MetaData.longitude' AS DOUBLE) AS meta_longitude,
        NULLIF(b.raw_json->>'$.MetaData.time_utc', '')     AS meta_time_utc_text,
        TRY_CAST(
            regexp_extract(b.raw_json->>'$.MetaData.time_utc',
                           '^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', 0) AS TIMESTAMP
        ) AS parsed_ts
    FROM raw_ais_stream b
    WHERE b.message_type = 'AidsToNavigationReport'
      AND b.received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
      AND NOT EXISTS (
            SELECT 1
            FROM silver_aids_to_navigation s
            WHERE s.received_at >= (SELECT from_ts FROM _run)
              AND s.received_at  = b.received_at
              AND s.payload_hash = md5(b.raw_json::VARCHAR)
      )
)
SELECT
    received_at,
    payload_hash,
    mmsi,
    message_id,
    COALESCE(parsed_ts, received_at) AS ts_utc,
    latitude,
    longitude,
    name,
    name_extension,
    aton_type_code,
    type_code,
    epfd_fix_type,
    position_accuracy,
    off_position,
    virtual_aton,
    assigned_mode,
    raim,
    ais_timestamp,
    dimension_a, dimension_b, dimension_c, dimension_d,
    mmsi_string, meta_latitude, meta_longitude, meta_time_utc_text
FROM windowed
WHERE mmsi IS NOT NULL
  AND latitude  IS NOT NULL AND latitude  BETWEEN -90.0  AND 90.0
  AND longitude IS NOT NULL AND longitude BETWEEN -180.0 AND 180.0;
