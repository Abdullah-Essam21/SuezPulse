-- ===========================================================================
-- 31_position_movement.sql - Phase 4 movement enrichment.
--
-- Recomputes the derived movement columns on fact_position_reports for every
-- MMSI listed in the temp table _movement_scope.  The caller decides the
-- scope:
--
--   * 30_gold_load.sql leaves _movement_scope populated with the MMSIs that
--     received new facts in this run.  Recomputing the whole chain for those
--     MMSIs means a late-arriving report also repairs the predecessor of the
--     row that follows it.
--   * the one-time backfill populates _movement_scope with every MMSI, so
--     legacy facts receive their movement metrics too.
--
-- _run carries the two configurable thresholds:
--   gap_threshold_minutes       -> is_signal_gap
--   max_plausible_speed_knots   -> is_invalid_movement
--
-- The original AIS measurements (speed_over_ground, course_over_ground,
-- coordinates, timestamps) are never overwritten.  Only the derived columns
-- added by Phase 4 are updated.
--
-- Formulas
--   elapsed_seconds           = timestamp_utc - previous_timestamp_utc
--   distance_from_previous_nm = Haversine, Earth radius 3440.065 nautical miles
--   calculated_speed_knots    = distance / (elapsed_seconds / 3600)
--   speed_difference_knots    = calculated_speed_knots - speed_over_ground
--   course_change_degrees     = signed shortest turn in [-180, 180)
-- ===========================================================================

DROP TABLE IF EXISTS _movement_metrics;

CREATE OR REPLACE TEMP TABLE _movement_metrics AS
WITH ordered AS (
    SELECT
        f.report_id,
        f.timestamp_utc,
        f.latitude,
        f.longitude,
        f.speed_over_ground,
        f.course_over_ground,
        LAG(f.timestamp_utc)       OVER w AS previous_timestamp_utc,
        LAG(f.latitude)            OVER w AS previous_latitude,
        LAG(f.longitude)           OVER w AS previous_longitude,
        LAG(f.course_over_ground)  OVER w AS previous_course_over_ground
    FROM fact_position_reports f
    WHERE f.mmsi IN (SELECT mmsi FROM _movement_scope)
    WINDOW w AS (PARTITION BY f.mmsi ORDER BY f.timestamp_utc, f.report_id)
),
calculated AS (
    SELECT
        o.*,
        p.gap_threshold_minutes,
        p.max_plausible_speed_knots,
        CASE
            WHEN o.previous_timestamp_utc IS NULL THEN NULL
            ELSE date_diff(
                'millisecond', o.previous_timestamp_utc, o.timestamp_utc
            ) / 1000.0
        END AS elapsed_seconds,
        CASE
            WHEN o.previous_latitude IS NULL OR o.previous_longitude IS NULL
                THEN NULL
            ELSE 2.0 * 3440.065 * asin(least(1.0, sqrt(
                power(sin(radians(o.latitude - o.previous_latitude) / 2.0), 2)
                + cos(radians(o.previous_latitude)) * cos(radians(o.latitude))
                  * power(sin(radians(o.longitude - o.previous_longitude) / 2.0), 2)
            )))
        END AS distance_from_previous_nm
    FROM ordered o
    CROSS JOIN (
        SELECT gap_threshold_minutes, max_plausible_speed_knots FROM _run
    ) p
),
with_speed AS (
    SELECT
        c.*,
        CASE
            WHEN c.elapsed_seconds IS NOT NULL AND c.elapsed_seconds > 0
                THEN c.distance_from_previous_nm / (c.elapsed_seconds / 3600.0)
            ELSE NULL
        END AS calculated_speed_knots
    FROM calculated c
)
SELECT
    report_id,
    previous_timestamp_utc,
    previous_latitude,
    previous_longitude,
    elapsed_seconds,
    distance_from_previous_nm,
    calculated_speed_knots,
    CASE
        WHEN calculated_speed_knots IS NOT NULL
         AND speed_over_ground IS NOT NULL
            THEN calculated_speed_knots - speed_over_ground
        ELSE NULL
    END AS speed_difference_knots,
    CASE
        WHEN course_over_ground IS NOT NULL
         AND previous_course_over_ground IS NOT NULL
            THEN ((course_over_ground - previous_course_over_ground + 540.0)
                  % 360.0) - 180.0
        ELSE NULL
    END AS course_change_degrees,
    CASE
        WHEN elapsed_seconds IS NULL THEN FALSE
        ELSE elapsed_seconds > gap_threshold_minutes * 60.0
    END AS is_signal_gap,
    CASE
        WHEN previous_timestamp_utc IS NULL THEN FALSE
        WHEN elapsed_seconds < 0 THEN TRUE
        WHEN elapsed_seconds = 0
         AND COALESCE(distance_from_previous_nm, 0.0) > 0 THEN TRUE
        WHEN calculated_speed_knots IS NOT NULL
         AND calculated_speed_knots > max_plausible_speed_knots THEN TRUE
        ELSE FALSE
    END AS is_invalid_movement
FROM with_speed;

MERGE INTO fact_position_reports AS t
USING _movement_metrics AS s
ON t.report_id = s.report_id
WHEN MATCHED THEN UPDATE SET
    previous_timestamp_utc    = s.previous_timestamp_utc,
    previous_latitude         = s.previous_latitude,
    previous_longitude        = s.previous_longitude,
    elapsed_seconds           = s.elapsed_seconds,
    distance_from_previous_nm = s.distance_from_previous_nm,
    calculated_speed_knots    = s.calculated_speed_knots,
    speed_difference_knots    = s.speed_difference_knots,
    course_change_degrees     = s.course_change_degrees,
    is_signal_gap             = s.is_signal_gap,
    is_invalid_movement       = s.is_invalid_movement;

DROP TABLE IF EXISTS _movement_metrics;
DROP TABLE IF EXISTS _movement_scope;
