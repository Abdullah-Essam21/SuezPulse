-- ===========================================================================
-- 25_port_dimension.sql - Build the Gold port dimension from silver_ports.
--
-- Phase 2 of the enrichment plan.  This is a Type 1 reference dimension:
-- one row per current UN/LOCODE, with no history.  The effective_* and
-- is_current columns are present for the spec's suggested schema and for a
-- future Type 2 upgrade, but remain Type 1 values here (effective_to NULL,
-- is_current TRUE).
--
-- KEY STRATEGY
--   port_key is an internal surrogate key from seq_dim_port.  Existing keys are
--   preserved on every reload; only genuinely new port codes receive a new key.
--   port_code remains the natural/business key and is UNIQUE.
--
-- NORMALIZATION
--   port_code, country_code and source are trimmed and upper/lower-cased;
--   port_name has runs of whitespace collapsed and is trimmed; empty strings
--   become NULL.  Coordinates are kept as the source values (already validated
--   in Silver) and the table CHECK constraints guard the ranges.
--
-- The transform only executes this script when silver_ports exists.  If the
-- reference loader has not run yet, dim_port simply stays empty.
-- ===========================================================================

CREATE OR REPLACE TEMP TABLE _port_normalized AS
SELECT
    upper(trim(port_code))                                          AS port_code,
    nullif(trim(regexp_replace(port_name, '\s+', ' ', 'g')), '')    AS port_name,
    nullif(upper(trim(country_code)), '')                           AS country_code,
    nullif(trim(zone_code), '')                                     AS zone_code,
    CAST(latitude  AS DOUBLE)                                       AS latitude,
    CAST(longitude AS DOUBLE)                                       AS longitude,
    lower(trim(source))                                             AS source,
    nullif(trim(source_version), '')                                AS source_version,
    loaded_at                                                       AS source_loaded_at
FROM silver_ports
WHERE port_code IS NOT NULL
  AND trim(port_code) <> '';

-- ---------------------------------------------------------------------------
-- Update existing ports.  Only write when a business attribute or the source
-- metadata actually changed, so a minute-by-minute transform does not churn
-- the dimension or its WAL.
-- ---------------------------------------------------------------------------
UPDATE dim_port AS d
SET port_name        = s.port_name,
    country_code     = s.country_code,
    zone_code        = s.zone_code,
    latitude         = s.latitude,
    longitude        = s.longitude,
    source           = s.source,
    source_version   = s.source_version,
    source_loaded_at = s.source_loaded_at,
    effective_from   = COALESCE(
                           s.source_loaded_at,
                           CURRENT_TIMESTAMP AT TIME ZONE 'UTC'
                       ),
    effective_to     = NULL,
    is_current       = TRUE
FROM _port_normalized s
WHERE d.port_code = s.port_code
  AND (
        d.port_name        IS DISTINCT FROM s.port_name
     OR d.country_code     IS DISTINCT FROM s.country_code
     OR d.zone_code        IS DISTINCT FROM s.zone_code
     OR d.latitude         IS DISTINCT FROM s.latitude
     OR d.longitude        IS DISTINCT FROM s.longitude
     OR d.source           IS DISTINCT FROM s.source
     OR d.source_version   IS DISTINCT FROM s.source_version
  );

-- ---------------------------------------------------------------------------
-- Insert new ports.  nextval() is evaluated only for rows that pass the
-- anti-join, so existing keys are never consumed or reassigned.
-- ---------------------------------------------------------------------------
INSERT INTO dim_port
    (port_key, port_code, port_name, country_code, zone_code,
     latitude, longitude, source, source_version, source_loaded_at,
     effective_from, effective_to, is_current)
SELECT
    nextval('seq_dim_port') AS port_key,
    s.port_code,
    s.port_name,
    s.country_code,
    s.zone_code,
    s.latitude,
    s.longitude,
    s.source,
    s.source_version,
    s.source_loaded_at,
    COALESCE(s.source_loaded_at, CURRENT_TIMESTAMP AT TIME ZONE 'UTC') AS effective_from,
    CAST(NULL AS TIMESTAMP) AS effective_to,
    TRUE AS is_current
FROM _port_normalized s
WHERE NOT EXISTS (
    SELECT 1 FROM dim_port d WHERE d.port_code = s.port_code
);

-- ---------------------------------------------------------------------------
-- Mirror the current reference snapshot.  A port removed from the source is
-- removed from this Type 1 dimension.  The EXISTS guard means an empty source
-- table never wipes a previously loaded dimension.
-- ---------------------------------------------------------------------------
DELETE FROM dim_port
WHERE EXISTS (SELECT 1 FROM _port_normalized)
  AND port_code NOT IN (SELECT port_code FROM _port_normalized);

DROP TABLE IF EXISTS _port_normalized;
