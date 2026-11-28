-- ===========================================================================
-- 17_reference_areas.sql - Load silver_maritime_areas (enrichment Phase 1).
--
-- Source: Marine Regions, Union of the ESRI Country shapefile and the
-- Exclusive Economic Zones (version 4, 2024-10), EPSG:4326.
--
-- This product is a union of country boundaries and EEZs.  It is NOT a legal
-- classification of territorial sea / contiguous zone / EEZ / high seas, so
-- the neutral `maritime_area` naming is used everywhere.
--
-- Full refresh: DELETE + INSERT, inside the caller's transaction.
-- ===========================================================================

DELETE FROM silver_maritime_areas;

INSERT INTO silver_maritime_areas
    (source_area_id, area_name, ogc_fid, mrgid_eez,
     territory_name, territory_iso3, sovereign_name, sovereign_iso3,
     pol_type, area_km2, centroid_lat, centroid_lon,
     geometry, source, source_version, source_file, loaded_at)
SELECT
    -- MRGID_EEZ is NULL for 42 landlocked-country features; the UNION name is
    -- unique across all 328 features, so it is a stable fallback key.
    COALESCE(CAST(MRGID_EEZ AS VARCHAR), 'UNION:' || "UNION") AS source_area_id,
    "UNION"                                                   AS area_name,
    OGC_FID,
    MRGID_EEZ,
    TERRITORY1,
    ISO_TER1,
    SOVEREIGN1,
    ISO_SOV1,
    POL_TYPE,
    AREA_KM2,
    Y_1,
    x_1,
    CASE WHEN ST_IsValid(geom) THEN geom ELSE ST_MakeValid(geom) END AS geometry,
    'marine_regions'                                          AS source,
    {{AREAS_VERSION}}                                         AS source_version,
    {{AREAS_SHP}}                                             AS source_file,
    CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP)   AS loaded_at
FROM ST_Read({{AREAS_SHP}})
WHERE geom IS NOT NULL
  AND NOT ST_IsEmpty(geom);
