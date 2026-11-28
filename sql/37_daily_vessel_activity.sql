-- ===========================================================================
-- 37_daily_vessel_activity.sql - Phase 8 daily vessel activity.
--
-- Rebuilds fact_daily_vessel_activity for every MMSI listed in the temp table
-- _daily_scope.  The caller decides the scope:
--
--   * a normal incremental run scopes the MMSIs that received new position
--     facts in this run (30_gold_load.sql leaves _position_candidates
--     populated for exactly this purpose);
--   * the one-time backfill, and any run after a threshold, port or date-range
--     change, scopes every MMSI in fact_position_reports.
--
-- Rebuilding a whole vessel - rather than appending to one date - is what makes
-- late-arriving observations safe: a new position can change the distance,
-- activity boundary, signal gap or port call of any day of that vessel.
--
-- GRAIN
--   One row per (UTC date, vessel) that has at least one position fact.
--
-- METRICS
--   position_count            positions observed on the UTC date
--   distance_traveled_nm      sum of distance_from_previous_nm WITHIN the day;
--                             the cross-midnight leg into the day's first
--                             observation is excluded, so distance covers the
--                             same interval as the within-day positions
--   moving_minutes            Phase 6 MOVING segments, prorated by date
--   stationary_minutes        Phase 6 STATIONARY segments, prorated by date
--   slow_movement_minutes     Phase 6 SLOW_MOVEMENT segments, prorated by date
--   high_speed_minutes        Phase 6 HIGH_SPEED segments, prorated by date
--   signal_gap_minutes        Phase 4 signal-gap intervals
--                             [previous_timestamp_utc, timestamp_utc],
--                             prorated by date
--   port_calls_count          Phase 7 calls whose ARRIVAL falls on the date
--   unique_ports_visited      distinct port_key among those calls
--   average_speed_knots       mean reported speed_over_ground on the date
--   maximum_speed_knots       highest reported speed_over_ground on the date
--
-- A segment or gap that crosses midnight is split at the day boundary, so the
-- minutes are attributed to the day in which they actually elapsed.  Signal
-- gap minutes come from the silence interval, not from the zero-length
-- SIGNAL_GAP segment that Phase 6 creates for the post-gap observation; this
-- measures the unreported time itself and avoids double counting.
--
-- The original AIS measurements are never modified.  Only derived daily rows
-- are replaced.
-- ===========================================================================

DROP TABLE IF EXISTS _daily_positions;
DROP TABLE IF EXISTS _daily_activity_minutes;
DROP TABLE IF EXISTS _daily_gap_minutes;
DROP TABLE IF EXISTS _daily_calls;
DROP TABLE IF EXISTS _daily_new;

-- ---------------------------------------------------------------------------
-- 1. Position aggregates per vessel-day.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _daily_positions AS
WITH scoped AS (
    SELECT
        f.mmsi,
        f.report_id,
        f.timestamp_utc,
        f.speed_over_ground,
        f.distance_from_previous_nm,
        CAST(strftime(f.timestamp_utc, '%Y%m%d') AS INTEGER) AS date_key
    FROM fact_position_reports f
    WHERE f.mmsi IN (SELECT mmsi FROM _daily_scope)
      AND f.timestamp_utc IS NOT NULL
),
ordered AS (
    SELECT
        s.*,
        ROW_NUMBER() OVER (
            PARTITION BY s.mmsi, s.date_key
            ORDER BY s.timestamp_utc, s.report_id
        ) AS rn
    FROM scoped s
)
SELECT
    o.mmsi,
    o.date_key,
    COUNT(*) AS position_count,
    SUM(
        CASE
            WHEN o.rn > 1 THEN COALESCE(o.distance_from_previous_nm, 0.0)
            ELSE 0.0
        END
    ) AS distance_traveled_nm,
    AVG(o.speed_over_ground) AS average_speed_knots,
    MAX(o.speed_over_ground) AS maximum_speed_knots
FROM ordered o
GROUP BY o.mmsi, o.date_key;

-- ---------------------------------------------------------------------------
-- 2. Activity minutes per vessel-day, split at midnight.
--
--    Only the four timed states are included.  UNKNOWN segments have no
--    duration column in the daily fact (the spec does not define one) and
--    SIGNAL_GAP time is measured from the gap interval in step 3 instead.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _daily_activity_minutes AS
WITH segments AS (
    SELECT
        a.mmsi,
        a.activity_state,
        a.activity_start_timestamp AS start_ts,
        a.activity_end_timestamp   AS end_ts
    FROM fact_vessel_activity a
    WHERE a.mmsi IN (SELECT mmsi FROM _daily_scope)
      AND a.activity_state IN (
          'STATIONARY', 'SLOW_MOVEMENT', 'MOVING', 'HIGH_SPEED'
      )
      AND a.activity_end_timestamp > a.activity_start_timestamp
),
expanded AS (
    SELECT
        s.mmsi,
        s.activity_state,
        s.start_ts,
        s.end_ts,
        d.day_start
    FROM segments s
    CROSS JOIN LATERAL (
        SELECT unnest(generate_series(
            date_trunc('day', s.start_ts),
            date_trunc('day', s.end_ts),
            INTERVAL 1 DAY
        )) AS day_start
    ) d
),
split_minutes AS (
    SELECT
        e.mmsi,
        e.activity_state,
        e.day_start,
        date_diff(
            'millisecond',
            greatest(e.start_ts, e.day_start),
            least(e.end_ts, e.day_start + INTERVAL 1 DAY)
        ) / 60000.0 AS minutes
    FROM expanded e
    WHERE least(e.end_ts, e.day_start + INTERVAL 1 DAY)
        > greatest(e.start_ts, e.day_start)
)
SELECT
    m.mmsi,
    CAST(strftime(m.day_start, '%Y%m%d') AS INTEGER) AS date_key,
    SUM(m.minutes) FILTER (WHERE m.activity_state = 'MOVING')
        AS moving_minutes,
    SUM(m.minutes) FILTER (WHERE m.activity_state = 'STATIONARY')
        AS stationary_minutes,
    SUM(m.minutes) FILTER (WHERE m.activity_state = 'SLOW_MOVEMENT')
        AS slow_movement_minutes,
    SUM(m.minutes) FILTER (WHERE m.activity_state = 'HIGH_SPEED')
        AS high_speed_minutes
FROM split_minutes m
GROUP BY m.mmsi, m.day_start;

-- ---------------------------------------------------------------------------
-- 3. Signal-gap minutes per vessel-day.
--
--    A Phase 4 gap interval runs from the previous accepted observation to the
--    observation that ended the silence.  It is split at midnight like an
--    activity segment, so a multi-day silence is attributed to the days it
--    actually spans.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _daily_gap_minutes AS
WITH gaps AS (
    SELECT
        f.mmsi,
        f.previous_timestamp_utc AS start_ts,
        f.timestamp_utc          AS end_ts
    FROM fact_position_reports f
    WHERE f.mmsi IN (SELECT mmsi FROM _daily_scope)
      AND COALESCE(f.is_signal_gap, FALSE)
      AND f.previous_timestamp_utc IS NOT NULL
      AND f.timestamp_utc > f.previous_timestamp_utc
),
expanded AS (
    SELECT
        g.mmsi,
        g.start_ts,
        g.end_ts,
        d.day_start
    FROM gaps g
    CROSS JOIN LATERAL (
        SELECT unnest(generate_series(
            date_trunc('day', g.start_ts),
            date_trunc('day', g.end_ts),
            INTERVAL 1 DAY
        )) AS day_start
    ) d
),
split_minutes AS (
    SELECT
        e.mmsi,
        e.day_start,
        date_diff(
            'millisecond',
            greatest(e.start_ts, e.day_start),
            least(e.end_ts, e.day_start + INTERVAL 1 DAY)
        ) / 60000.0 AS minutes
    FROM expanded e
    WHERE least(e.end_ts, e.day_start + INTERVAL 1 DAY)
        > greatest(e.start_ts, e.day_start)
)
SELECT
    g.mmsi,
    CAST(strftime(g.day_start, '%Y%m%d') AS INTEGER) AS date_key,
    SUM(g.minutes) AS signal_gap_minutes
FROM split_minutes g
GROUP BY g.mmsi, g.day_start;

-- ---------------------------------------------------------------------------
-- 4. Port calls per vessel-day, counted by arrival date.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _daily_calls AS
SELECT
    c.mmsi,
    CAST(strftime(c.arrival_timestamp, '%Y%m%d') AS INTEGER) AS date_key,
    COUNT(*)                   AS port_calls_count,
    COUNT(DISTINCT c.port_key) AS unique_ports_visited
FROM fact_port_calls c
WHERE c.mmsi IN (SELECT mmsi FROM _daily_scope)
GROUP BY c.mmsi, CAST(strftime(c.arrival_timestamp, '%Y%m%d') AS INTEGER);

-- ---------------------------------------------------------------------------
-- 5. Combine.  Position rows are the base: a vessel-day exists exactly when
--    at least one position was observed, so position_count is never zero.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _daily_new AS
SELECT
    p.mmsi,
    p.date_key,
    p.position_count,
    p.distance_traveled_nm,
    COALESCE(a.moving_minutes, 0.0)        AS moving_minutes,
    COALESCE(a.stationary_minutes, 0.0)    AS stationary_minutes,
    COALESCE(a.slow_movement_minutes, 0.0) AS slow_movement_minutes,
    COALESCE(a.high_speed_minutes, 0.0)    AS high_speed_minutes,
    COALESCE(g.signal_gap_minutes, 0.0)    AS signal_gap_minutes,
    COALESCE(c.port_calls_count, 0)        AS port_calls_count,
    COALESCE(c.unique_ports_visited, 0)    AS unique_ports_visited,
    p.average_speed_knots,
    p.maximum_speed_knots,
    CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP) AS created_at
FROM _daily_positions p
LEFT JOIN _daily_activity_minutes a
  ON a.mmsi = p.mmsi AND a.date_key = p.date_key
LEFT JOIN _daily_gap_minutes g
  ON g.mmsi = p.mmsi AND g.date_key = p.date_key
LEFT JOIN _daily_calls c
  ON c.mmsi = p.mmsi AND c.date_key = p.date_key;

-- ---------------------------------------------------------------------------
-- 6. Replace only the scoped vessels' history.
-- ---------------------------------------------------------------------------
DELETE FROM fact_daily_vessel_activity
WHERE mmsi IN (SELECT mmsi FROM _daily_scope);

INSERT INTO fact_daily_vessel_activity (
    date_key, mmsi, position_count, distance_traveled_nm,
    moving_minutes, stationary_minutes, slow_movement_minutes,
    high_speed_minutes, signal_gap_minutes,
    port_calls_count, unique_ports_visited,
    average_speed_knots, maximum_speed_knots, created_at
)
SELECT
    date_key, mmsi, position_count, distance_traveled_nm,
    moving_minutes, stationary_minutes, slow_movement_minutes,
    high_speed_minutes, signal_gap_minutes,
    port_calls_count, unique_ports_visited,
    average_speed_knots, maximum_speed_knots, created_at
FROM _daily_new
ORDER BY mmsi, date_key;

DROP TABLE IF EXISTS _daily_new;
DROP TABLE IF EXISTS _daily_calls;
DROP TABLE IF EXISTS _daily_gap_minutes;
DROP TABLE IF EXISTS _daily_activity_minutes;
DROP TABLE IF EXISTS _daily_positions;
DROP TABLE IF EXISTS _daily_scope;
