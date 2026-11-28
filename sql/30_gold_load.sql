-- ===========================================================================
-- 30_gold_load.sql - Silver -> Gold (Star Schema).
--
-- Runs in six ordered steps, then leaves _movement_scope for
-- 31_position_movement.sql, which fills the Phase 4 derived movement columns.
-- It also leaves _position_candidates for 32_position_maritime_area.sql, which
-- uses the inserted facts as the Phase 5 incremental scope:
--   1. Upsert dim_vessel from the newest non-null static value per MMSI
--      (SCD Type 1). Three Silver tables can carry static detail:
--         silver_ship_static                     Class A, type 5  (richest)
--         silver_class_b_static                  Class B, type 24
--         silver_class_b_positions (message 19)  Class B, carries name/type/dims
--   2. Backfill "stub" dimension rows for MMSIs only ever seen in positions.
--   3. Append new position facts from BOTH Class A and Class B positions.
--   4. Append a row to fact_voyage_updates for every destination / ETA /
--      draught change seen in this run.
--   5. Point dim_vessel's denormalised voyage columns at the newest change.
--   6. Upsert dim_aid_to_navigation. Independent of the vessel chain: Aids to
--      Navigation are marks, not ships, and live in their own dimension.
--
-- Steps 1 and 2 MUST precede steps 3-5: DuckDB enforces the FOREIGN KEYs on
-- fact_position_reports.mmsi and fact_voyage_updates.mmsi, so every vessel has
-- to exist in dim_vessel before any of its facts are written. Step 4 must
-- precede step 5, because step 5 derives dim_vessel from the rows step 4
-- appends. Step 6 is self-contained and only needs Silver.
--
-- DOWNGRADE PROTECTION
-- Class B carries no IMO and frequently no dimensions, so a naive
-- "newest report wins" would let a fresh Class B broadcast erase detail already
-- learned from a Class A type-5 message. Two mechanisms prevent that:
--
--   * Within a run, each field is resolved independently with
--     arg_max(field, received_at) FILTER (WHERE field IS NOT NULL), i.e. the
--     newest NON-NULL value of that field across every observation in the
--     window - not the values of the newest row.
--   * Across runs, the MERGE writes COALESCE(new, existing) so an absent value
--     never blanks a stored one.
--
-- Net effect: the newest non-null value of each field wins, and a richer Class A
-- record is never degraded by a later sparse Class B broadcast.
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- 1. dim_vessel - newest non-null static value wins, per field
-- ---------------------------------------------------------------------------
MERGE INTO dim_vessel AS t
USING (
    SELECT
        mmsi,
        arg_max(imo, received_at)              FILTER (WHERE imo              IS NOT NULL) AS imo,
        arg_max(vessel_name, received_at)      FILTER (WHERE vessel_name      IS NOT NULL) AS vessel_name,
        arg_max(call_sign, received_at)        FILTER (WHERE call_sign        IS NOT NULL) AS call_sign,
        arg_max(vessel_type_code, received_at) FILTER (WHERE vessel_type_code IS NOT NULL) AS vessel_type_code,
        arg_max(length_meters, received_at)    FILTER (WHERE length_meters    IS NOT NULL) AS length_meters,
        arg_max(width_meters, received_at)     FILTER (WHERE width_meters     IS NOT NULL) AS width_meters,
        MAX(received_at)                       AS updated_at
    FROM (
        -- Class A static (type 5): the richest source, the only one with IMO.
        SELECT
            CAST(mmsi AS VARCHAR)                               AS mmsi,
            imo                                                 AS imo,
            vessel_name                                         AS vessel_name,
            call_sign                                           AS call_sign,
            vessel_type_code                                    AS vessel_type_code,
            CAST(NULLIF(dimension_a + dimension_b, 0) AS FLOAT) AS length_meters,
            CAST(NULLIF(dimension_c + dimension_d, 0) AS FLOAT) AS width_meters,
            received_at                                         AS received_at
        FROM silver_ship_static
        WHERE received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)

        UNION ALL

        -- Class B static (type 24). ReportA supplies the name, ReportB the
        -- call sign / ship type / dimensions; the Silver layer has already
        -- discarded whichever part flagged itself invalid.
        SELECT
            CAST(mmsi AS VARCHAR),
            CAST(NULL AS INTEGER),
            ship_name,
            call_sign,
            vessel_type_code,
            CAST(NULLIF(dimension_a + dimension_b, 0) AS FLOAT),
            CAST(NULLIF(dimension_c + dimension_d, 0) AS FLOAT),
            received_at
        FROM silver_class_b_static
        WHERE received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)

        UNION ALL

        -- Extended Class B position (type 19) carries name/type/dimensions in
        -- the same frame as the position.
        SELECT
            CAST(mmsi AS VARCHAR),
            CAST(NULL AS INTEGER),
            ship_name,
            CAST(NULL AS VARCHAR),
            vessel_type_code,
            CAST(NULLIF(dimension_a + dimension_b, 0) AS FLOAT),
            CAST(NULLIF(dimension_c + dimension_d, 0) AS FLOAT),
            received_at
        FROM silver_class_b_positions
        WHERE message_id = 19
          AND received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
    ) AS static_observations
    GROUP BY mmsi
) AS s
ON t.mmsi = s.mmsi
WHEN MATCHED AND (t.updated_at IS NULL OR s.updated_at >= t.updated_at) THEN UPDATE SET
    imo              = COALESCE(s.imo, t.imo),
    vessel_name      = COALESCE(s.vessel_name, t.vessel_name),
    call_sign        = COALESCE(s.call_sign, t.call_sign),
    vessel_type_code = COALESCE(s.vessel_type_code, t.vessel_type_code),
    length_meters    = COALESCE(s.length_meters, t.length_meters),
    width_meters     = COALESCE(s.width_meters, t.width_meters),
    updated_at       = s.updated_at
WHEN NOT MATCHED THEN INSERT
    (mmsi, imo, vessel_name, call_sign, vessel_type_code, length_meters, width_meters, updated_at)
    VALUES
    (s.mmsi, s.imo, s.vessel_name, s.call_sign, s.vessel_type_code, s.length_meters, s.width_meters, s.updated_at);

-- ---------------------------------------------------------------------------
-- 2. dim_vessel - stub rows for position-only MMSIs
--
-- Covers Class A and Class B alike. Without this, vessels that never broadcast
-- static data could not have their position facts inserted at all (foreign key),
-- and dashboards could not join the fact table to the dimension for them.
-- `updated_at` is set to the latest observation time, so a real static report
-- arriving later always replaces the stub.
-- ---------------------------------------------------------------------------
INSERT INTO dim_vessel (mmsi, vessel_name, updated_at)
WITH observed AS (
    SELECT CAST(mmsi AS VARCHAR) AS mmsi, ship_name, received_at
    FROM silver_position_reports
    WHERE received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)

    UNION ALL

    SELECT CAST(mmsi AS VARCHAR), ship_name, received_at
    FROM silver_class_b_positions
    WHERE received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
)
SELECT
    o.mmsi                                                          AS mmsi,
    COALESCE(arg_max(o.ship_name, o.received_at), MAX(o.ship_name)) AS vessel_name,
    MAX(o.received_at)                                              AS updated_at
FROM observed o
WHERE NOT EXISTS (
    SELECT 1 FROM dim_vessel d WHERE d.mmsi = o.mmsi
)
GROUP BY o.mmsi;

-- ---------------------------------------------------------------------------
-- 3. fact_position_reports - append new position facts
--
-- Both transponder classes land in the SAME fact table, distinguished by
-- `transponder_class` ('A'/'B') and `position_source` (the exact message type).
-- Class B has no navigational status, so that column is NULL for those rows.
--
-- The natural key (mmsi, timestamp_utc, latitude, longitude) makes the load
-- idempotent. Two sources of duplication are handled:
--   * across runs   -> the NOT EXISTS anti-join against the existing facts
--   * within a batch-> the ROW_NUMBER ranking (the anti-join cannot see rows
--                      inserted by the very same statement)
-- AIS receivers frequently relay the same report more than once; collapsing
-- those keeps the fact table free of exact duplicates.
--
-- Movement columns are filled by 31_position_movement.sql, which runs after
-- this script.  The candidates are staged first so the movement step knows
-- which MMSIs need their predecessor chain recomputed (a late-arriving report
-- can change the predecessor of an existing row).
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS _position_candidates;
DROP TABLE IF EXISTS _movement_scope;

CREATE OR REPLACE TEMP TABLE _position_candidates AS
WITH candidates AS (
    -- Class A (message types 1/2/3)
    SELECT
        CAST(mmsi AS VARCHAR)      AS mmsi,
        ts_utc                     AS timestamp_utc,
        latitude                   AS latitude,
        longitude                  AS longitude,
        speed_over_ground          AS speed_over_ground,
        course_over_ground         AS course_over_ground,
        true_heading               AS true_heading,
        navigational_status_code   AS navigational_status_code,
        'A'                        AS transponder_class,
        'PositionReport'           AS position_source,
        received_at                AS received_at,
        payload_hash               AS payload_hash
    FROM silver_position_reports
    WHERE received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)

    UNION ALL

    -- Class B (message types 18/19)
    SELECT
        CAST(mmsi AS VARCHAR),
        ts_utc,
        latitude,
        longitude,
        speed_over_ground,
        course_over_ground,
        true_heading,
        CAST(NULL AS INTEGER),
        'B',
        CASE message_id
            WHEN 18 THEN 'StandardClassBPositionReport'
            WHEN 19 THEN 'ExtendedClassBPositionReport'
            ELSE 'ClassBPositionReport'
        END,
        received_at,
        payload_hash
    FROM silver_class_b_positions
    WHERE received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
),
ranked AS (
    SELECT
        c.*,
        ROW_NUMBER() OVER (
            PARTITION BY c.mmsi, c.timestamp_utc, c.latitude, c.longitude
            ORDER BY c.received_at, c.payload_hash
        ) AS rn
    FROM candidates c
    WHERE NOT EXISTS (
        SELECT 1
        FROM fact_position_reports f
        WHERE f.mmsi          = c.mmsi
          AND f.timestamp_utc = c.timestamp_utc
          AND f.latitude      = c.latitude
          AND f.longitude     = c.longitude
    )
)
SELECT
    mmsi, timestamp_utc, latitude, longitude,
    speed_over_ground, course_over_ground, true_heading, navigational_status_code,
    transponder_class, position_source, received_at, payload_hash
FROM ranked
WHERE rn = 1;

INSERT INTO fact_position_reports
    (report_id, mmsi, timestamp_utc, latitude, longitude,
     speed_over_ground, course_over_ground, true_heading, navigational_status_code,
     transponder_class, position_source)
SELECT
    nextval('seq_fact_position_reports') AS report_id,
    mmsi, timestamp_utc, latitude, longitude,
    speed_over_ground, course_over_ground, true_heading, navigational_status_code,
    transponder_class, position_source
FROM _position_candidates;

-- Every MMSI that received a fact in this run has its full movement chain
-- recomputed.  This repairs the predecessor of the row that follows a
-- late-arriving observation as well as filling the new rows themselves.
CREATE OR REPLACE TEMP TABLE _movement_scope AS
SELECT DISTINCT mmsi FROM _position_candidates;

-- ---------------------------------------------------------------------------
-- 4. fact_voyage_updates - destination / ETA / draught change history
--
-- A vessel re-broadcasts its type-5 static data every few minutes, but its
-- voyage (destination, ETA, draught) only changes a handful of times per trip.
-- Copying every broadcast would bury the signal, so a row is written ONLY when
-- the voyage state actually changes. This keeps the table a compact event log.
--
-- WHAT COUNTS AS A CHANGE
--   A field is compared against the last value KNOWN for that vessel: the
--   previous report inside this window, or - for the first report of the window
--   - the value already stored in dim_vessel. A NULL in a report means "not
--   restated this time", never "cleared", so it is ignored. A row is emitted
--   when at least one field is newly stated AND differs from the known value.
--
-- Each emitted row is a COMPLETE SNAPSHOT: fields that were not restated in the
-- triggering report are carried forward, so every row describes the whole
-- voyage as it stood at that moment and needs no self-join to interpret.
--
-- IDEMPOTENCY: besides the change test, the insert is guarded by an anti-join
-- on the natural key (mmsi, reported_at). Voyage state converges - once
-- dim_vessel holds a value, re-processing the same report finds no difference -
-- so a repeated or rewound window cannot duplicate history.
-- ---------------------------------------------------------------------------
INSERT INTO fact_voyage_updates
    (voyage_id, mmsi, reported_at, destination, eta_month, eta_day, eta_hour, eta_minute,
     eta_resolved_at, draught_meters, imo, received_at)
WITH observed AS (
    -- Reports that actually state something; a type-5 with no voyage data can
    -- never change the voyage and is skipped early.
    SELECT
        CAST(s.mmsi AS VARCHAR) AS mmsi,
        s.ts_utc                AS reported_at,
        s.received_at           AS received_at,
        s.destination           AS destination,
        s.eta_month             AS eta_month,
        s.eta_day               AS eta_day,
        s.eta_hour              AS eta_hour,
        s.eta_minute            AS eta_minute,
        s.eta_resolved_at       AS eta_resolved_at,
        s.draught_meters        AS draught_meters,
        s.imo                   AS imo
    FROM silver_ship_static s
    WHERE s.received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
      AND (s.destination IS NOT NULL
           OR s.eta_resolved_at IS NOT NULL
           OR s.draught_meters IS NOT NULL)
),
carried AS (
    -- Last non-null value seen in an EARLIER report of this window. IGNORE
    -- NULLS is what implements "a missing field is not a change".
    SELECT
        o.*,
        last_value(o.destination     IGNORE NULLS) OVER w AS prev_destination,
        last_value(o.eta_month       IGNORE NULLS) OVER w AS prev_eta_month,
        last_value(o.eta_day         IGNORE NULLS) OVER w AS prev_eta_day,
        last_value(o.eta_hour        IGNORE NULLS) OVER w AS prev_eta_hour,
        last_value(o.eta_minute      IGNORE NULLS) OVER w AS prev_eta_minute,
        last_value(o.eta_resolved_at IGNORE NULLS) OVER w AS prev_eta_resolved_at,
        last_value(o.draught_meters  IGNORE NULLS) OVER w AS prev_draught_meters
    FROM observed o
    WINDOW w AS (
        PARTITION BY o.mmsi
        ORDER BY o.received_at, o.reported_at
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
    )
),
last_voyage AS (
    -- Across runs: the ETA components of the newest stored voyage row. Only the
    -- components are needed here - dim_vessel already carries destination, ETA
    -- and draught forward.
    SELECT mmsi, eta_month, eta_day, eta_hour, eta_minute
    FROM (
        SELECT
            mmsi, eta_month, eta_day, eta_hour, eta_minute, reported_at, received_at,
            ROW_NUMBER() OVER (
                PARTITION BY mmsi ORDER BY reported_at DESC, received_at DESC
            ) AS rn
        FROM fact_voyage_updates
    )
    WHERE rn = 1
),
state AS (
    SELECT
        c.mmsi,
        c.reported_at,
        c.received_at,
        c.imo,
        -- Complete snapshot: this report's value, else the previous one in the
        -- window, else what is already stored.
        COALESCE(c.destination,     c.prev_destination,     d.destination)     AS destination,
        COALESCE(c.eta_month,       c.prev_eta_month,       lv.eta_month)      AS eta_month,
        COALESCE(c.eta_day,         c.prev_eta_day,         lv.eta_day)        AS eta_day,
        COALESCE(c.eta_hour,        c.prev_eta_hour,        lv.eta_hour)       AS eta_hour,
        COALESCE(c.eta_minute,      c.prev_eta_minute,      lv.eta_minute)      AS eta_minute,
        COALESCE(c.eta_resolved_at, c.prev_eta_resolved_at, d.eta_resolved_at) AS eta_resolved_at,
        COALESCE(c.draught_meters,  c.prev_draught_meters,  d.draught_meters)  AS draught_meters,
        -- What the vessel's voyage was known to be before this report.
        COALESCE(c.prev_destination,     d.destination)     AS base_destination,
        COALESCE(c.prev_eta_resolved_at, d.eta_resolved_at) AS base_eta_resolved_at,
        COALESCE(c.prev_draught_meters,  d.draught_meters)  AS base_draught_meters
    FROM carried c
    LEFT JOIN dim_vessel  d  ON d.mmsi  = c.mmsi
    LEFT JOIN last_voyage lv ON lv.mmsi = c.mmsi
)
SELECT
    nextval('seq_fact_voyage_updates') AS voyage_id,
    s.mmsi,
    s.reported_at,
    s.destination,
    s.eta_month, s.eta_day, s.eta_hour, s.eta_minute,
    s.eta_resolved_at,
    s.draught_meters,
    s.imo,
    s.received_at
FROM state s
WHERE (
        (s.destination     IS NOT NULL AND s.destination     IS DISTINCT FROM s.base_destination)
     OR (s.eta_resolved_at IS NOT NULL AND s.eta_resolved_at IS DISTINCT FROM s.base_eta_resolved_at)
     OR (s.draught_meters  IS NOT NULL AND s.draught_meters  IS DISTINCT FROM s.base_draught_meters)
      )
  AND NOT EXISTS (
        SELECT 1 FROM fact_voyage_updates f
        WHERE f.mmsi = s.mmsi AND f.reported_at = s.reported_at
      );

-- ---------------------------------------------------------------------------
-- 5. dim_vessel - denormalise the latest voyage state
--
-- The trailing voyage columns are a cache of the newest row in
-- fact_voyage_updates, so readers get the current voyage without touching the
-- history table. Each row inserted in step 4 is a complete snapshot, so the
-- newest one per vessel is simply copied over.
--
-- Scoping to this run's rows is what keeps `voyage_updated_at` meaningful: it
-- records when the voyage last CHANGED, not when it was last re-broadcast.
-- ---------------------------------------------------------------------------
UPDATE dim_vessel AS d
SET destination       = v.destination,
    eta_resolved_at   = v.eta_resolved_at,
    draught_meters    = v.draught_meters,
    voyage_updated_at = v.reported_at
FROM (
    SELECT mmsi, destination, eta_resolved_at, draught_meters, reported_at
    FROM (
        SELECT
            mmsi, destination, eta_resolved_at, draught_meters, reported_at, received_at,
            ROW_NUMBER() OVER (
                PARTITION BY mmsi ORDER BY reported_at DESC, received_at DESC
            ) AS rn
        FROM fact_voyage_updates
        WHERE received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
    )
    WHERE rn = 1
) AS v
WHERE d.mmsi = v.mmsi;

-- ---------------------------------------------------------------------------
-- 6. dim_aid_to_navigation - Aids to Navigation dimension
--
-- Self-contained: it reads only Silver and shares nothing with the vessel
-- chain above. AtoN are navigational marks (buoys, beacons, virtual marks),
-- not ships, and identify themselves with MMSI-range numbers - typically
-- 99xxxxxxx. They are deliberately kept OUT of dim_vessel and
-- fact_position_reports so vessel counts, averages and joins stay clean.
--
-- Same SCD Type 1 contract as dim_vessel: the newest NON-NULL value of each
-- field wins, never a whole row. Many AtoN restate only their position, so a
-- row-per-row "newest wins" would blank the name and type; resolving the
-- fields independently keeps them.
--
-- NOTE: aisstream is not currently relaying message type 21 (verified over
-- ~30,000 live messages in three receiver-dense regions), so on live data this
-- step inserts nothing. It is written to exactly the same contract as the
-- other loads, so the dimension fills in by itself the moment the feed starts
-- carrying AtoN traffic - no code change required.
-- ---------------------------------------------------------------------------
MERGE INTO dim_aid_to_navigation AS t
USING (
    SELECT
        mmsi,
        arg_max(name, received_at)             FILTER (WHERE name              IS NOT NULL) AS name,
        arg_max(name_extension, received_at)   FILTER (WHERE name_extension    IS NOT NULL) AS name_extension,
        arg_max(aton_type_code, received_at)   FILTER (WHERE aton_type_code    IS NOT NULL) AS aton_type_code,
        arg_max(type_code, received_at)        FILTER (WHERE type_code         IS NOT NULL) AS type_code,
        arg_max(epfd_fix_type, received_at)    FILTER (WHERE epfd_fix_type     IS NOT NULL) AS epfd_fix_type,
        arg_max(latitude, received_at)         FILTER (WHERE latitude          IS NOT NULL) AS latitude,
        arg_max(longitude, received_at)        FILTER (WHERE longitude         IS NOT NULL) AS longitude,
        arg_max(position_accuracy, received_at) FILTER (WHERE position_accuracy IS NOT NULL) AS position_accuracy,
        arg_max(length_meters, received_at)    FILTER (WHERE length_meters     IS NOT NULL) AS length_meters,
        arg_max(width_meters, received_at)     FILTER (WHERE width_meters      IS NOT NULL) AS width_meters,
        arg_max(off_position, received_at)     FILTER (WHERE off_position      IS NOT NULL) AS off_position,
        arg_max(virtual_aton, received_at)     FILTER (WHERE virtual_aton      IS NOT NULL) AS virtual_aton,
        MAX(received_at)                       AS updated_at
    FROM (
        SELECT
            CAST(mmsi AS VARCHAR) AS mmsi,
            received_at           AS received_at,
            name                  AS name,
            name_extension        AS name_extension,
            aton_type_code        AS aton_type_code,
            type_code             AS type_code,
            epfd_fix_type         AS epfd_fix_type,
            latitude              AS latitude,
            longitude             AS longitude,
            position_accuracy     AS position_accuracy,
            -- Dimensions are only meaningful when nonzero; a zero-length mark
            -- would otherwise look like real geometry.
            CAST(NULLIF(dimension_a + dimension_b, 0) AS FLOAT) AS length_meters,
            CAST(NULLIF(dimension_c + dimension_d, 0) AS FLOAT) AS width_meters,
            off_position          AS off_position,
            virtual_aton          AS virtual_aton
        FROM silver_aids_to_navigation
        WHERE received_at BETWEEN (SELECT from_ts FROM _run) AND (SELECT to_ts FROM _run)
    ) AS observations
    GROUP BY mmsi
) AS s
ON t.mmsi = s.mmsi
WHEN MATCHED AND (t.updated_at IS NULL OR s.updated_at >= t.updated_at) THEN UPDATE SET
    name              = COALESCE(s.name, t.name),
    name_extension    = COALESCE(s.name_extension, t.name_extension),
    aton_type_code    = COALESCE(s.aton_type_code, t.aton_type_code),
    type_code         = COALESCE(s.type_code, t.type_code),
    epfd_fix_type     = COALESCE(s.epfd_fix_type, t.epfd_fix_type),
    latitude          = COALESCE(s.latitude, t.latitude),
    longitude         = COALESCE(s.longitude, t.longitude),
    position_accuracy = COALESCE(s.position_accuracy, t.position_accuracy),
    length_meters     = COALESCE(s.length_meters, t.length_meters),
    width_meters      = COALESCE(s.width_meters, t.width_meters),
    off_position      = COALESCE(s.off_position, t.off_position),
    virtual_aton      = COALESCE(s.virtual_aton, t.virtual_aton),
    updated_at        = s.updated_at
WHEN NOT MATCHED THEN INSERT
    (mmsi, name, name_extension, aton_type_code, type_code, epfd_fix_type,
     latitude, longitude, position_accuracy, length_meters, width_meters,
     off_position, virtual_aton, updated_at)
    VALUES
    (s.mmsi, s.name, s.name_extension, s.aton_type_code, s.type_code, s.epfd_fix_type,
     s.latitude, s.longitude, s.position_accuracy, s.length_meters, s.width_meters,
     s.off_position, s.virtual_aton, s.updated_at);
