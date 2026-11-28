-- ===========================================================================
-- 33_vessel_activity.sql - Phase 6 vessel activity segmentation.
--
-- Rebuilds fact_vessel_activity for every MMSI listed in the temp table
-- _activity_scope.  The caller decides the scope:
--
--   * a normal incremental run scopes the MMSIs that received new position
--     facts in this run (30_gold_load.sql leaves _position_candidates
--     populated for exactly this purpose);
--   * the one-time backfill, and any run after the activity thresholds change,
--     populate _activity_scope with every MMSI in fact_position_reports.
--
-- Rebuilding a whole MMSI - rather than appending to its last segment - is what
-- makes late-arriving observations safe: a report inserted out of order can
-- change the predecessor chain and therefore every segment boundary after it.
--
-- CLASSIFICATION
--   Each observation receives one activity_state from its reported
--   speed_over_ground (the same measurement the spec calls "speed"):
--
--     is_signal_gap            -> SIGNAL_GAP
--     speed is NULL            -> UNKNOWN
--     speed <= stationary_max  -> STATIONARY
--     speed <= slow_max        -> SLOW_MOVEMENT
--     speed <= high_speed_min  -> MOVING
--     otherwise                -> HIGH_SPEED
--
--   The three boundaries come from _run, so they are configuration, never
--   literals in the transformation logic.
--
-- SEGMENTATION
--   Observations are ordered per vessel by (timestamp_utc, report_id).  A new
--   segment starts at the first observation and whenever activity_state
--   changes.  Because a signal-gap observation is classified SIGNAL_GAP, a
--   segment never spans a gap: the gap starts its own segment, and the normal
--   activity that follows starts another one.
--
--   Consecutive observations with the same state are grouped.  This includes
--   consecutive SIGNAL_GAP observations, so signal_gap_count can be greater
--   than one even though it is usually exactly one.
--
-- METRICS
--   activity_start/end_timestamp  first / last observation in the segment
--   duration_minutes              end - start (wall-clock, not observation sum)
--   distance_nm                   sum of distance_from_previous_nm BETWEEN the
--                                 first and last observation of the segment
--   average_speed_knots           distance_nm / duration, NULL when duration=0
--   max_speed_knots               highest reported speed_over_ground
--   position_count                observations in the segment
--   signal_gap_count              observations flagged is_signal_gap
--
--   The jump INTO a segment (distance from the previous segment's last
--   observation) is deliberately excluded: it crosses a state boundary or a
--   gap and is not part of the activity being described.  This keeps distance
--   and duration measured over the same interval, so average speed is
--   internally consistent.
--
-- The original AIS measurements are never modified; only the derived segment
-- rows are replaced.
-- ===========================================================================

DROP TABLE IF EXISTS _activity_segments;

CREATE OR REPLACE TEMP TABLE _activity_segments AS
WITH classified AS (
    SELECT
        f.report_id,
        f.mmsi,
        f.timestamp_utc,
        f.latitude,
        f.longitude,
        f.speed_over_ground,
        f.distance_from_previous_nm,
        COALESCE(f.is_signal_gap, FALSE) AS is_signal_gap,
        CASE
            WHEN COALESCE(f.is_signal_gap, FALSE) THEN 'SIGNAL_GAP'
            WHEN f.speed_over_ground IS NULL THEN 'UNKNOWN'
            WHEN f.speed_over_ground <= r.stationary_max_knots THEN 'STATIONARY'
            WHEN f.speed_over_ground <= r.slow_max_knots THEN 'SLOW_MOVEMENT'
            WHEN f.speed_over_ground <= r.high_speed_min_knots THEN 'MOVING'
            ELSE 'HIGH_SPEED'
        END AS activity_state
    FROM fact_position_reports f
    CROSS JOIN (
        SELECT stationary_max_knots, slow_max_knots, high_speed_min_knots
        FROM _run
    ) r
    WHERE f.mmsi IN (SELECT mmsi FROM _activity_scope)
),
marked AS (
    SELECT
        c.*,
        CASE
            WHEN ROW_NUMBER() OVER w = 1 THEN TRUE
            WHEN c.activity_state IS DISTINCT FROM LAG(c.activity_state) OVER w
                THEN TRUE
            ELSE FALSE
        END AS is_new_segment
    FROM classified c
    WINDOW w AS (
        PARTITION BY c.mmsi
        ORDER BY c.timestamp_utc, c.report_id
    )
),
numbered AS (
    SELECT
        m.*,
        SUM(CASE WHEN m.is_new_segment THEN 1 ELSE 0 END) OVER (
            PARTITION BY m.mmsi
            ORDER BY m.timestamp_utc, m.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS segment_number
    FROM marked m
),
positioned AS (
    SELECT
        n.*,
        ROW_NUMBER() OVER (
            PARTITION BY n.mmsi, n.segment_number
            ORDER BY n.timestamp_utc, n.report_id
        ) AS rn,
        COUNT(*) OVER (
            PARTITION BY n.mmsi, n.segment_number
        ) AS position_count,
        FIRST_VALUE(n.timestamp_utc) OVER (
            PARTITION BY n.mmsi, n.segment_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS segment_start_ts,
        LAST_VALUE(n.timestamp_utc) OVER (
            PARTITION BY n.mmsi, n.segment_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS segment_end_ts,
        FIRST_VALUE(n.latitude) OVER (
            PARTITION BY n.mmsi, n.segment_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS start_latitude,
        FIRST_VALUE(n.longitude) OVER (
            PARTITION BY n.mmsi, n.segment_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS start_longitude,
        LAST_VALUE(n.latitude) OVER (
            PARTITION BY n.mmsi, n.segment_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS end_latitude,
        LAST_VALUE(n.longitude) OVER (
            PARTITION BY n.mmsi, n.segment_number
            ORDER BY n.timestamp_utc, n.report_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        ) AS end_longitude
    FROM numbered n
),
aggregated AS (
    SELECT
        p.mmsi,
        p.segment_number,
        p.activity_state,
        MIN(p.segment_start_ts) AS activity_start_timestamp,
        MIN(p.segment_end_ts)   AS activity_end_timestamp,
        MIN(p.start_latitude)   AS start_latitude,
        MIN(p.start_longitude)  AS start_longitude,
        MIN(p.end_latitude)     AS end_latitude,
        MIN(p.end_longitude)    AS end_longitude,
        MIN(p.position_count)   AS position_count,
        SUM(
            CASE
                WHEN p.rn > 1 THEN COALESCE(p.distance_from_previous_nm, 0.0)
                ELSE 0.0
            END
        ) AS distance_nm,
        MAX(p.speed_over_ground) AS max_speed_knots,
        COUNT(*) FILTER (WHERE p.is_signal_gap) AS signal_gap_count
    FROM positioned p
    GROUP BY p.mmsi, p.segment_number, p.activity_state
)
SELECT
    a.mmsi,
    a.activity_start_timestamp,
    a.activity_end_timestamp,
    a.activity_state,
    a.start_latitude,
    a.start_longitude,
    a.end_latitude,
    a.end_longitude,
    date_diff(
        'millisecond', a.activity_start_timestamp, a.activity_end_timestamp
    ) / 60000.0 AS duration_minutes,
    a.distance_nm,
    CASE
        WHEN date_diff(
                 'millisecond', a.activity_start_timestamp, a.activity_end_timestamp
             ) > 0
            THEN a.distance_nm
                 / (date_diff(
                        'millisecond',
                        a.activity_start_timestamp,
                        a.activity_end_timestamp
                    ) / 3600000.0)
        ELSE NULL
    END AS average_speed_knots,
    a.max_speed_knots,
    a.position_count,
    a.signal_gap_count
FROM aggregated a;

-- Replace only the scoped vessels' history.  Unaffected vessels keep their
-- existing segments untouched.
DELETE FROM fact_vessel_activity
WHERE mmsi IN (SELECT mmsi FROM _activity_scope);

INSERT INTO fact_vessel_activity (
    activity_id, mmsi,
    activity_start_timestamp, activity_end_timestamp, activity_state,
    start_latitude, start_longitude, end_latitude, end_longitude,
    duration_minutes, distance_nm, average_speed_knots, max_speed_knots,
    position_count, signal_gap_count
)
SELECT
    nextval('seq_fact_vessel_activity') AS activity_id,
    mmsi,
    activity_start_timestamp,
    activity_end_timestamp,
    activity_state,
    start_latitude,
    start_longitude,
    end_latitude,
    end_longitude,
    duration_minutes,
    distance_nm,
    average_speed_knots,
    max_speed_knots,
    position_count,
    signal_gap_count
FROM _activity_segments
ORDER BY mmsi, activity_start_timestamp, activity_state;

DROP TABLE IF EXISTS _activity_segments;
DROP TABLE IF EXISTS _activity_scope;
