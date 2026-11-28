-- ===========================================================================
-- 35_port_calls.sql - Phase 7 port call detection.
--
-- Turns the per-position port observations written by 34_position_port.sql
-- into one row per inferred vessel visit to one port.
--
-- SCOPE
--   Rebuilds every port call of the MMSIs listed in _port_call_scope:
--
--   * a normal incremental run scopes the vessels that received new facts, so
--     a new observation can open, extend or close their latest call;
--   * the one-time backfill, a radius/dwell/area change, or a port-reference
--     reload scopes every vessel.
--
--   Rebuilding a whole vessel is necessary for the same reason as Phase 6: a
--   late-arriving observation can change where a run starts and ends.
--
-- DETECTION (rule version v2)
--   1. Order each vessel's observations by (timestamp_utc, report_id).
--   2. A "presence run" is a maximal consecutive sequence of observations whose
--      nearest port is the same and inside the detection radius.  An
--      observation outside every radius, or near a different port, ends the
--      run.  This is the "continuous presence" requirement: a vessel that
--      leaves and re-enters produces two visits, not one.
--   3. Two CONTIGUOUS runs (no observation outside every radius between them)
--      are merged into one visit when their ports are at most
--      AIS_PORT_AREA_RADIUS_NM apart.  This is the dense-terminal fix: a
--      stationary vessel whose nearest terminal alternates (Singapore berth
--      drift) stays one visit.  A run separated by an outside observation is
--      never merged, so a real departure is preserved.
--   4. The merged visit reports the dominant port: the port with the most
--      in-radius observations, then the longest presence, then the lowest
--      port_key.  Metrics are recomputed from the underlying runs, never by
--      summing pre-computed call rows.
--   5. arrival_timestamp is the first observation of the visit; departure is
--      the last observation of the visit.  The true crossing lies between the
--      last inside observation and the next outside one; using the last inside
--      observation is the conservative choice and keeps the metrics supported
--      by evidence.
--   6. is_open is TRUE when the visit reaches the vessel's last observation,
--      i.e. no departure was observed.  departure_timestamp/departure_* then
--      hold the last known position inside the radius, not an observed
--      crossing.
--   7. A visit becomes a port call only when its observed dwell is at least
--      AIS_MIN_PORT_DWELL_MINUTES.  Shorter presences are passing traffic, not
--      calls.
--
-- METRICS
--   duration_minutes             departure - arrival (including any merged gap)
--   positions_inside_port        observations in the visit
--   minimum_distance_to_port_nm  closest approach to any port in the visit
--   average/maximum_speed_knots  reported speed_over_ground inside the visit
--
-- CONFIDENCE (rule version v2)
--   HIGH    >= 3 observations AND maximum reported speed <= the Phase 6
--           SLOW_MOVEMENT upper bound (stationary/slow behaviour).
--   MEDIUM  >= 2 observations, but not HIGH (movement less conclusive).
--   LOW     a single observation (possible only when the minimum dwell is 0).
--   The exact thresholds are documented in docs/ENRICHMENT.md and versioned
--   with the port_calls_v2 marker.
--
-- DESTINATION VALIDATION
--   The latest destination reported at or before arrival is compared with the
--   detected port.  The result is recorded, never used to override the spatial
--   evidence:
--     MATCHED         the destination names the detected port (code or name),
--                     resolves to the same port, or resolves to a port in the
--                     same country within AIS_DESTINATION_MATCH_RADIUS_NM
--     UNMATCHED       destination is present but names something else
--     MISSING         no destination was reported
--     INVALID_FORMAT  destination is blank/punctuation only, or absurdly long
--
-- The original AIS measurements are never modified.  Only derived port-call
-- rows are replaced.
-- ===========================================================================

DROP TABLE IF EXISTS _port_call_observations;
DROP TABLE IF EXISTS _port_call_runs;
DROP TABLE IF EXISTS _port_call_visits;
DROP TABLE IF EXISTS _port_call_destinations;
DROP TABLE IF EXISTS _destination_resolution;
DROP TABLE IF EXISTS _destination_matches;
DROP TABLE IF EXISTS _port_calls_new;

-- ---------------------------------------------------------------------------
-- 1. Observations for the scoped vessels.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _port_call_observations AS
SELECT
    f.report_id,
    f.mmsi,
    f.timestamp_utc,
    f.latitude,
    f.longitude,
    f.speed_over_ground,
    f.port_key,
    f.distance_to_port_nm,
    COALESCE(f.within_port_radius, FALSE) AS within_port_radius
FROM fact_position_reports f
WHERE f.mmsi IN (SELECT mmsi FROM _port_call_scope);

-- ---------------------------------------------------------------------------
-- 2. Number the presence runs.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _port_call_runs AS
WITH ordered AS (
    SELECT
        o.*,
        LEAD(o.timestamp_utc) OVER w AS next_timestamp_utc
    FROM _port_call_observations o
    WINDOW w AS (
        PARTITION BY o.mmsi
        ORDER BY o.timestamp_utc, o.report_id
    )
),
marked AS (
    SELECT
        o.*,
        CASE
            WHEN o.port_key IS NULL THEN NULL
            WHEN LAG(o.port_key) OVER w IS DISTINCT FROM o.port_key THEN 1
            ELSE 0
        END AS is_new_run
    FROM ordered o
    WINDOW w AS (
        PARTITION BY o.mmsi
        ORDER BY o.timestamp_utc, o.report_id
    )
),
numbered AS (
    SELECT
        m.*,
        SUM(CASE WHEN m.is_new_run = 1 THEN 1 ELSE 0 END) OVER (
            PARTITION BY m.mmsi
            ORDER BY m.timestamp_utc, m.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS run_number
    FROM marked m
),
positioned AS (
    SELECT
        n.*,
        FIRST_VALUE(n.latitude) OVER (
            PARTITION BY n.mmsi, n.run_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS arrival_latitude,
        FIRST_VALUE(n.longitude) OVER (
            PARTITION BY n.mmsi, n.run_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS arrival_longitude,
        LAST_VALUE(n.latitude) OVER (
            PARTITION BY n.mmsi, n.run_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS departure_latitude,
        LAST_VALUE(n.longitude) OVER (
            PARTITION BY n.mmsi, n.run_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS departure_longitude,
        -- The last row of the run carries the timestamp of the first
        -- observation after it, or NULL when the data ends inside the port.
        LAST_VALUE(n.next_timestamp_utc) OVER (
            PARTITION BY n.mmsi, n.run_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS run_next_timestamp_utc
    FROM numbered n
    WHERE n.port_key IS NOT NULL
)
SELECT
    p.mmsi,
    p.run_number,
    p.port_key,
    MIN(p.timestamp_utc)                    AS arrival_timestamp,
    MAX(p.timestamp_utc)                    AS departure_timestamp,
    MIN(p.arrival_latitude)                 AS arrival_latitude,
    MIN(p.arrival_longitude)                AS arrival_longitude,
    MIN(p.departure_latitude)               AS departure_latitude,
    MIN(p.departure_longitude)              AS departure_longitude,
    COUNT(*)                                AS positions_inside_port,
    COUNT(p.speed_over_ground)              AS speed_observations,
    MIN(p.distance_to_port_nm)              AS minimum_distance_to_port_nm,
    AVG(p.speed_over_ground)                AS average_speed_knots,
    MAX(p.speed_over_ground)                AS maximum_speed_knots,
    MIN(p.run_next_timestamp_utc)           AS run_next_timestamp_utc
FROM positioned p
GROUP BY p.mmsi, p.run_number, p.port_key;

-- ---------------------------------------------------------------------------
-- 3. Merge contiguous runs in the same port area into one visit.
--
--    Contiguity is exact: the previous run's "next observation" is the current
--    run's arrival.  If an observation outside every radius intervened, the
--    previous next timestamp is earlier than the current arrival and the runs
--    stay separate.  This is deliberately stricter than a time-gap merge: it
--    can never hide an observed departure.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _port_call_visits AS
WITH ordered_runs AS (
    SELECT
        r.*,
        LAG(r.port_key) OVER w AS previous_port_key,
        LAG(r.run_next_timestamp_utc) OVER w AS previous_next_timestamp_utc
    FROM _port_call_runs r
    WINDOW w AS (
        PARTITION BY r.mmsi
        ORDER BY r.arrival_timestamp, r.port_key
    )
),
flagged AS (
    SELECT
        o.*,
        CASE
            WHEN o.previous_port_key IS NULL THEN 1
            WHEN o.previous_next_timestamp_utc IS DISTINCT FROM o.arrival_timestamp
                THEN 1
            WHEN cur.latitude IS NULL OR cur.longitude IS NULL
              OR prev.latitude IS NULL OR prev.longitude IS NULL THEN 1
            WHEN 2.0 * 3440.065 * asin(least(1.0, sqrt(
                     power(sin(radians(cur.latitude - prev.latitude) / 2.0), 2)
                     + cos(radians(prev.latitude)) * cos(radians(cur.latitude))
                       * power(sin(radians(cur.longitude - prev.longitude) / 2.0), 2)
                 ))) > (SELECT port_area_radius_nm FROM _run)
                THEN 1
            ELSE 0
        END AS is_new_visit
    FROM ordered_runs o
    LEFT JOIN dim_port cur  ON cur.port_key = o.port_key
    LEFT JOIN dim_port prev ON prev.port_key = o.previous_port_key
),
numbered AS (
    SELECT
        f.*,
        SUM(f.is_new_visit) OVER (
            PARTITION BY f.mmsi
            ORDER BY f.arrival_timestamp, f.port_key
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS visit_number
    FROM flagged f
),
aggregated AS (
    SELECT
        n.mmsi,
        n.visit_number,
        MIN(n.arrival_timestamp)                    AS arrival_timestamp,
        MAX(n.departure_timestamp)                  AS departure_timestamp,
        SUM(n.positions_inside_port)                AS positions_inside_port,
        MIN(n.minimum_distance_to_port_nm)          AS minimum_distance_to_port_nm,
        SUM(n.average_speed_knots * n.speed_observations)
            / NULLIF(SUM(n.speed_observations), 0)  AS average_speed_knots,
        MAX(n.maximum_speed_knots)                  AS maximum_speed_knots,
        arg_min(n.arrival_latitude, n.arrival_timestamp)
            AS arrival_latitude,
        arg_min(n.arrival_longitude, n.arrival_timestamp)
            AS arrival_longitude,
        arg_max(n.departure_latitude, n.departure_timestamp)
            AS departure_latitude,
        arg_max(n.departure_longitude, n.departure_timestamp)
            AS departure_longitude,
        bool_or(n.run_next_timestamp_utc IS NULL)   AS is_open
    FROM numbered n
    GROUP BY n.mmsi, n.visit_number
),
dominant AS (
    SELECT
        n.mmsi,
        n.visit_number,
        n.port_key,
        ROW_NUMBER() OVER (
            PARTITION BY n.mmsi, n.visit_number
            ORDER BY n.positions_inside_port DESC,
                     date_diff(
                         'millisecond', n.arrival_timestamp, n.departure_timestamp
                     ) DESC,
                     n.port_key ASC
        ) AS rn
    FROM numbered n
)
SELECT
    a.mmsi,
    d.port_key,
    a.arrival_timestamp,
    a.departure_timestamp,
    a.positions_inside_port,
    a.minimum_distance_to_port_nm,
    a.average_speed_knots,
    a.maximum_speed_knots,
    a.arrival_latitude,
    a.arrival_longitude,
    a.departure_latitude,
    a.departure_longitude,
    a.is_open
FROM aggregated a
JOIN dominant d
  ON d.mmsi = a.mmsi
 AND d.visit_number = a.visit_number
 AND d.rn = 1;

-- ---------------------------------------------------------------------------
-- 4. Latest destination at or before each visit's arrival.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _port_call_destinations AS
SELECT
    v.*,
    d.destination,
    regexp_replace(
        upper(trim(d.destination)), '[^A-Z0-9]', '', 'g'
    ) AS destination_token
FROM _port_call_visits v
LEFT JOIN LATERAL (
    SELECT vv.destination
    FROM fact_voyage_updates vv
    WHERE vv.mmsi = v.mmsi
      AND vv.reported_at <= v.arrival_timestamp
    ORDER BY vv.reported_at DESC, vv.voyage_id DESC
    LIMIT 1
) d ON TRUE;

-- ---------------------------------------------------------------------------
-- 5. Resolve each distinct destination token to one reference port.
--
--    Priority: exact port code, exact normalized port name, then a port code
--    contained at the start or end of a longer token (e.g. "SGSIN PEBGB").
--    A token that does not resolve stays unresolved and is UNMATCHED unless
--    the old direct code/name comparison already matches.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _destination_resolution AS
WITH tokens AS (
    SELECT DISTINCT destination_token AS token
    FROM _port_call_destinations
    WHERE destination_token IS NOT NULL
      AND destination_token <> ''
),
by_code AS (
    SELECT
        t.token,
        p.port_key,
        p.port_name,
        p.country_code,
        p.latitude,
        p.longitude,
        1 AS priority,
        0 AS detail_rank
    FROM tokens t
    JOIN dim_port p ON p.port_code = t.token
),
by_name AS (
    SELECT
        t.token,
        p.port_key,
        p.port_name,
        p.country_code,
        p.latitude,
        p.longitude,
        2 AS priority,
        0 AS detail_rank
    FROM tokens t
    JOIN dim_port p
      ON regexp_replace(
             upper(trim(p.port_name)), '[^A-Z0-9]', '', 'g'
         ) = t.token
    WHERE NOT EXISTS (
        SELECT 1 FROM by_code c WHERE c.token = t.token
    )
),
by_prefix AS (
    SELECT
        t.token,
        p.port_key,
        p.port_name,
        p.country_code,
        p.latitude,
        p.longitude,
        3 AS priority,
        CASE WHEN substr(t.token, 1, 5) = p.port_code THEN 0 ELSE 1 END
            AS detail_rank
    FROM tokens t
    JOIN dim_port p
      ON length(t.token) > 5
     AND (
          substr(t.token, 1, 5) = p.port_code
          OR substr(t.token, length(t.token) - 4, 5) = p.port_code
     )
    WHERE NOT EXISTS (
        SELECT 1 FROM by_code c WHERE c.token = t.token
    )
      AND NOT EXISTS (
        SELECT 1 FROM by_name n WHERE n.token = t.token
    )
),
resolved AS (
    SELECT * FROM by_code
    UNION ALL
    SELECT * FROM by_name
    UNION ALL
    SELECT * FROM by_prefix
)
SELECT
    token,
    port_key,
    port_name,
    country_code,
    latitude,
    longitude
FROM resolved
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY token
    ORDER BY priority, detail_rank, port_key
) = 1;

-- ---------------------------------------------------------------------------
-- 6. Match each resolved token to the detected ports of the scoped visits.
--
--    A broad destination such as SGSIN can therefore match the terminal
--    SGTPG: same country and within AIS_DESTINATION_MATCH_RADIUS_NM.  The
--    country guard prevents a broad code from matching a nearby port across a
--    border (e.g. Singapore vs Batam).
--
--    zone_code is deliberately NOT a match criterion: the Upply zone is a
--    broad region (AS-SIN alone spans 13 countries), so a zone match would
--    link unrelated ports thousands of nautical miles apart.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _destination_matches AS
WITH detected_ports AS (
    SELECT DISTINCT v.port_key
    FROM _port_call_visits v
)
SELECT
    r.token,
    p.port_key
FROM _destination_resolution r
CROSS JOIN detected_ports d
JOIN dim_port p ON p.port_key = d.port_key
WHERE r.port_key = d.port_key
   OR (
        r.country_code IS NOT NULL
        AND p.country_code IS NOT NULL
        AND r.country_code = p.country_code
        AND 2.0 * 3440.065 * asin(least(1.0, sqrt(
                power(sin(radians(p.latitude - r.latitude) / 2.0), 2)
                + cos(radians(r.latitude)) * cos(radians(p.latitude))
                  * power(sin(radians(p.longitude - r.longitude) / 2.0), 2)
            ))) <= (SELECT destination_match_radius_nm FROM _run)
   )
GROUP BY r.token, p.port_key;

-- ---------------------------------------------------------------------------
-- 7. Validate the reported destination against the detected port.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _port_calls_new AS
WITH with_status AS (
    SELECT
        d.*,
        CASE
            WHEN d.destination IS NULL OR trim(d.destination) = ''
                THEN 'MISSING'
            WHEN upper(trim(d.destination)) = upper(p.port_code)
              OR upper(trim(d.destination)) = upper(p.port_name)
              OR regexp_replace(
                     upper(trim(d.destination)), '[^A-Z0-9]', '', 'g'
                 ) LIKE '%' || p.port_code || '%'
              OR (
                     length(regexp_replace(
                         upper(trim(d.destination)), '[^A-Z0-9]', '', 'g'
                     )) >= 4
                     AND regexp_replace(
                             upper(p.port_name), '[^A-Z0-9]', '', 'g'
                         ) LIKE '%' || regexp_replace(
                             upper(trim(d.destination)), '[^A-Z0-9]', '', 'g'
                         ) || '%'
                 )
                THEN 'MATCHED'
            WHEN EXISTS (
                SELECT 1
                FROM _destination_matches m
                WHERE m.token = d.destination_token
                  AND m.port_key = d.port_key
            )
                THEN 'MATCHED'
            WHEN regexp_replace(
                     upper(trim(d.destination)), '[^A-Z0-9]', '', 'g'
                 ) = ''
              OR length(trim(d.destination)) > 60
                THEN 'INVALID_FORMAT'
            ELSE 'UNMATCHED'
        END AS destination_match_status
    FROM _port_call_destinations d
    LEFT JOIN dim_port p ON p.port_key = d.port_key
),
measured AS (
    SELECT
        s.mmsi,
        s.port_key,
        s.arrival_timestamp,
        s.departure_timestamp,
        date_diff(
            'millisecond', s.arrival_timestamp, s.departure_timestamp
        ) / 60000.0 AS duration_minutes,
        s.arrival_latitude,
        s.arrival_longitude,
        s.departure_latitude,
        s.departure_longitude,
        s.minimum_distance_to_port_nm,
        s.positions_inside_port,
        s.average_speed_knots,
        s.maximum_speed_knots,
        s.is_open,
        s.destination_match_status
    FROM with_status s
)
SELECT
    m.mmsi,
    m.port_key,
    m.arrival_timestamp,
    m.departure_timestamp,
    m.duration_minutes,
    m.arrival_latitude,
    m.arrival_longitude,
    m.departure_latitude,
    m.departure_longitude,
    m.minimum_distance_to_port_nm,
    m.positions_inside_port,
    m.average_speed_knots,
    m.maximum_speed_knots,
    'RADIUS_DWELL' AS detection_method,
    CASE
        WHEN m.positions_inside_port >= 3
         AND m.maximum_speed_knots IS NOT NULL
         AND m.maximum_speed_knots <= r.slow_max_knots
            THEN 'HIGH'
        WHEN m.positions_inside_port >= 2
            THEN 'MEDIUM'
        ELSE 'LOW'
    END AS confidence_level,
    m.is_open,
    m.destination_match_status,
    CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP) AS created_at
FROM measured m
CROSS JOIN (
    SELECT slow_max_knots FROM _run
) r
WHERE m.duration_minutes >= (SELECT min_port_dwell_minutes FROM _run);

-- ---------------------------------------------------------------------------
-- 8. Replace only the scoped vessels' history.
-- ---------------------------------------------------------------------------
DELETE FROM fact_port_calls
WHERE mmsi IN (SELECT mmsi FROM _port_call_scope);

INSERT INTO fact_port_calls (
    port_call_key, mmsi, port_key,
    arrival_timestamp, departure_timestamp, duration_minutes,
    arrival_latitude, arrival_longitude,
    departure_latitude, departure_longitude,
    minimum_distance_to_port_nm, positions_inside_port,
    average_speed_knots, maximum_speed_knots,
    detection_method, confidence_level, is_open,
    destination_match_status, created_at
)
SELECT
    nextval('seq_fact_port_calls') AS port_call_key,
    mmsi,
    port_key,
    arrival_timestamp,
    departure_timestamp,
    duration_minutes,
    arrival_latitude,
    arrival_longitude,
    departure_latitude,
    departure_longitude,
    minimum_distance_to_port_nm,
    positions_inside_port,
    average_speed_knots,
    maximum_speed_knots,
    detection_method,
    confidence_level,
    is_open,
    destination_match_status,
    created_at
FROM _port_calls_new
ORDER BY mmsi, arrival_timestamp, port_key;

DROP TABLE IF EXISTS _port_calls_new;
DROP TABLE IF EXISTS _destination_matches;
DROP TABLE IF EXISTS _destination_resolution;
DROP TABLE IF EXISTS _port_call_destinations;
DROP TABLE IF EXISTS _port_call_visits;
DROP TABLE IF EXISTS _port_call_runs;
DROP TABLE IF EXISTS _port_call_observations;
DROP TABLE IF EXISTS _port_call_scope;
