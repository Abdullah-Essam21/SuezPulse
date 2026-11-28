-- ===========================================================================
-- 32_position_maritime_area.sql - Phase 5 maritime spatial enrichment.
--
-- Assigns maritime_area_key to the position facts listed in the temp table
-- _spatial_scope.  The caller decides the scope:
--
--   * 30_gold_load.sql leaves _position_candidates populated with the facts
--     inserted in this run, so a normal incremental run only enriches them.
--   * the one-time backfill, and any run after the reference snapshot changes,
--     populate _spatial_scope with every report_id.
--
-- The caller must have loaded the DuckDB spatial extension before executing
-- this script.  transform.py does that through reference.ensure_spatial().
--
-- MATCHING
--   A valid AIS coordinate becomes a POINT(longitude, latitude) and is tested
--   against silver_maritime_areas.geometry with ST_Covers().  ST_Covers is used
--   instead of ST_Contains so a point exactly on a polygon boundary still
--   matches.  The polygon stays in Silver; Gold only receives the key.
--
--   Coordinates outside [-90, 90] / [-180, 180], and NULL coordinates, are
--   never turned into a point.  They receive maritime_area_key = NULL.
--
-- OVERLAP RESOLUTION
--   Marine Regions UNION features can overlap (joint regimes, overlapping
--   claims, land + EEZ unions).  A point may therefore fall inside more than
--   one polygon.  The match is deterministic: the smallest area_km2 wins,
--   with source_area_id as the tie-break.  Smaller features are the more
--   specific match; the tie-break keeps the result stable across runs.
--
-- UNMATCHED
--   A valid point that falls in no area is left NULL.  The quality check
--   reports it as an unmatched observation; no value is invented.
--
-- The original AIS measurements are never modified.  Only maritime_area_key
-- is written.
-- ===========================================================================

DROP TABLE IF EXISTS _position_area_matches;

CREATE OR REPLACE TEMP TABLE _position_area_matches AS
WITH points AS (
    SELECT
        f.report_id,
        CASE
            WHEN f.latitude  IS NOT NULL
             AND f.longitude IS NOT NULL
             AND f.latitude  BETWEEN -90.0  AND 90.0
             AND f.longitude BETWEEN -180.0 AND 180.0
                THEN ST_Point(f.longitude, f.latitude)
            ELSE NULL
        END AS geom
    FROM fact_position_reports f
    WHERE f.report_id IN (SELECT report_id FROM _spatial_scope)
),
candidates AS (
    SELECT
        p.report_id,
        d.maritime_area_key,
        ROW_NUMBER() OVER (
            PARTITION BY p.report_id
            ORDER BY d.area_km2 ASC NULLS LAST, d.source_area_id ASC
        ) AS rn
    FROM points p
    JOIN silver_maritime_areas a
      ON p.geom IS NOT NULL
     AND ST_Covers(a.geometry, p.geom)
    JOIN dim_maritime_area d
      ON d.source_area_id = a.source_area_id
)
SELECT report_id, maritime_area_key
FROM candidates
WHERE rn = 1;

-- Assign the deterministic match.
UPDATE fact_position_reports AS f
SET maritime_area_key = m.maritime_area_key
FROM _position_area_matches AS m
WHERE f.report_id = m.report_id;

-- Any scoped fact without a match (invalid coordinate, or a valid point in no
-- polygon) is explicitly reset to NULL.  This also clears a stale key when the
-- reference snapshot no longer contains the area a fact used to match.
UPDATE fact_position_reports AS f
SET maritime_area_key = NULL
WHERE f.report_id IN (SELECT report_id FROM _spatial_scope)
  AND NOT EXISTS (
      SELECT 1
      FROM _position_area_matches m
      WHERE m.report_id = f.report_id
  );

DROP TABLE IF EXISTS _position_area_matches;
DROP TABLE IF EXISTS _spatial_scope;
