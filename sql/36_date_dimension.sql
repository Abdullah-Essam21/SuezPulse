-- ===========================================================================
-- 36_date_dimension.sql - Phase 8 date dimension.
--
-- Regenerates dim_date for the inclusive range in _run.date_start ..
-- _run.date_end.  The caller only executes this script when the range
-- signature changes or the table is empty, so a normal incremental run does
-- not touch the dimension.
--
-- WHY A LOCAL CALENDAR
--   The date dimension is deterministic and cheap to generate, so there is no
--   reason to download it.  A fixed, configurable range means the keys are
--   stable across runs and always cover the warehouse's timestamps.
--
-- FIELDS
--   date_key      YYYYMMDD integer, the business key (e.g. 20261016)
--   date          the calendar date
--   year/quarter/month/day_of_month
--   month_name    English month name
--   week          ISO 8601 week number (1..53)
--   day_of_week   ISO 8601 day number (Monday=1 .. Sunday=7)
--   day_name      English day name
--   is_weekend    Saturday or Sunday
--
-- The table is fully replaced, which is safe because dim_date is deterministic
-- for a given range and fact_daily_vessel_activity references it logically.
-- ===========================================================================

DELETE FROM dim_date;

INSERT INTO dim_date (
    date_key, date, year, quarter, month, month_name, week,
    day_of_month, day_of_week, day_name, is_weekend
)
SELECT
    CAST(strftime(d, '%Y%m%d') AS INTEGER) AS date_key,
    CAST(d AS DATE)                        AS date,
    year(d)                                AS year,
    quarter(d)                             AS quarter,
    month(d)                               AS month,
    monthname(d)                           AS month_name,
    weekofyear(d)                          AS week,
    day(d)                                 AS day_of_month,
    isodow(d)                              AS day_of_week,
    dayname(d)                             AS day_name,
    isodow(d) >= 6                         AS is_weekend
FROM generate_series(
    (SELECT date_start FROM _run),
    (SELECT date_end FROM _run),
    INTERVAL 1 DAY
) AS calendar(d)
ORDER BY date_key;
