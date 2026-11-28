-- ===========================================================================
-- 26_maritime_area_dimension.sql - Build the Gold maritime area dimension.
--
-- Phase 3 of the enrichment plan.  This is a Type 1 reference dimension built
-- from silver_maritime_areas (Marine Regions EEZ + country union v4):
-- one row per current source UNION feature, with no history.  The effective_*
-- and is_current columns are present for the spec's suggested schema and for a
-- future Type 2 upgrade, but remain Type 1 values here (effective_to NULL,
-- is_current TRUE).
--
-- GEOMETRY
--   The polygon is intentionally NOT copied into Gold.  Point-in-polygon work
--   (Phase 5) runs against silver_maritime_areas, which keeps the geometry and
--   its RTREE index.  dim_maritime_area only carries the analytical key and
--   descriptive attributes, keeping the serving artifact small.
--
-- KEY STRATEGY
--   maritime_area_key is an internal surrogate key from seq_dim_maritime_area.
--   Existing keys are preserved on every reload; only genuinely new source
--   areas receive a new key.  source_area_id (MRGID_EEZ or UNION:<name>) is the
--   natural/business key and is UNIQUE.
--
-- NORMALIZATION
--   Text fields are trimmed; source_area_id / area_name have runs of whitespace
--   collapsed; ISO codes are upper-cased; empty strings become NULL.  Source
--   identifiers are preserved rather than discarded.
--
-- The transform only executes this script when silver_maritime_areas exists.
-- If the reference loader has not run yet, dim_maritime_area simply stays empty.
-- ===========================================================================

CREATE OR REPLACE TEMP TABLE _area_normalized AS
SELECT
    trim(regexp_replace(source_area_id, '\s+', ' ', 'g'))        AS source_area_id,
    trim(regexp_replace(area_name, '\s+', ' ', 'g'))             AS area_name,
    nullif(upper(trim(territory_iso3)), '')                      AS country_code,
    nullif(trim(regexp_replace(territory_name, '\s+', ' ', 'g')), '') AS territory_name,
    nullif(trim(regexp_replace(sovereign_name, '\s+', ' ', 'g')), '') AS sovereign_name,
    nullif(upper(trim(sovereign_iso3)), '')                      AS sovereign_iso3,
    nullif(trim(pol_type), '')                                   AS pol_type,
    CAST(area_km2 AS BIGINT)                                     AS area_km2,
    CAST(centroid_lat AS DOUBLE)                                 AS centroid_lat,
    CAST(centroid_lon AS DOUBLE)                                 AS centroid_lon,
    lower(trim(source))                                          AS source,
    nullif(trim(source_version), '')                             AS source_version,
    loaded_at                                                    AS source_loaded_at
FROM silver_maritime_areas
WHERE source_area_id IS NOT NULL
  AND trim(source_area_id) <> '';

-- ---------------------------------------------------------------------------
-- Update existing areas.  Only write when a business attribute or the source
-- metadata actually changed, so a minute-by-minute transform does not churn
-- the dimension or its WAL.
-- ---------------------------------------------------------------------------
UPDATE dim_maritime_area AS d
SET area_name        = s.area_name,
    country_code     = s.country_code,
    territory_name   = s.territory_name,
    sovereign_name   = s.sovereign_name,
    sovereign_iso3   = s.sovereign_iso3,
    pol_type         = s.pol_type,
    area_km2         = s.area_km2,
    centroid_lat     = s.centroid_lat,
    centroid_lon     = s.centroid_lon,
    source           = s.source,
    source_version   = s.source_version,
    source_loaded_at = s.source_loaded_at,
    effective_from   = COALESCE(
                           s.source_loaded_at,
                           CURRENT_TIMESTAMP AT TIME ZONE 'UTC'
                       ),
    effective_to     = NULL,
    is_current       = TRUE
FROM _area_normalized s
WHERE d.source_area_id = s.source_area_id
  AND (
        d.area_name        IS DISTINCT FROM s.area_name
     OR d.country_code     IS DISTINCT FROM s.country_code
     OR d.territory_name   IS DISTINCT FROM s.territory_name
     OR d.sovereign_name   IS DISTINCT FROM s.sovereign_name
     OR d.sovereign_iso3   IS DISTINCT FROM s.sovereign_iso3
     OR d.pol_type         IS DISTINCT FROM s.pol_type
     OR d.area_km2         IS DISTINCT FROM s.area_km2
     OR d.centroid_lat     IS DISTINCT FROM s.centroid_lat
     OR d.centroid_lon     IS DISTINCT FROM s.centroid_lon
     OR d.source           IS DISTINCT FROM s.source
     OR d.source_version   IS DISTINCT FROM s.source_version
  );

-- ---------------------------------------------------------------------------
-- Insert new areas.  nextval() is evaluated only for rows that pass the
-- anti-join, so existing keys are never consumed or reassigned.
-- ---------------------------------------------------------------------------
INSERT INTO dim_maritime_area
    (maritime_area_key, source_area_id, area_name, country_code,
     territory_name, sovereign_name, sovereign_iso3, pol_type,
     area_km2, centroid_lat, centroid_lon, source, source_version,
     source_loaded_at, effective_from, effective_to, is_current)
SELECT
    nextval('seq_dim_maritime_area') AS maritime_area_key,
    s.source_area_id,
    s.area_name,
    s.country_code,
    s.territory_name,
    s.sovereign_name,
    s.sovereign_iso3,
    s.pol_type,
    s.area_km2,
    s.centroid_lat,
    s.centroid_lon,
    s.source,
    s.source_version,
    s.source_loaded_at,
    COALESCE(s.source_loaded_at, CURRENT_TIMESTAMP AT TIME ZONE 'UTC') AS effective_from,
    CAST(NULL AS TIMESTAMP) AS effective_to,
    TRUE AS is_current
FROM _area_normalized s
WHERE NOT EXISTS (
    SELECT 1 FROM dim_maritime_area d WHERE d.source_area_id = s.source_area_id
);

-- ---------------------------------------------------------------------------
-- Mirror the current reference snapshot.  An area removed from the source is
-- removed from this Type 1 dimension.  The EXISTS guard means an empty source
-- table never wipes a previously loaded dimension.
-- ---------------------------------------------------------------------------
DELETE FROM dim_maritime_area
WHERE EXISTS (SELECT 1 FROM _area_normalized)
  AND source_area_id NOT IN (SELECT source_area_id FROM _area_normalized);

DROP TABLE IF EXISTS _area_normalized;
