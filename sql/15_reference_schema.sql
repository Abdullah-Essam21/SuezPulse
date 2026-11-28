-- ===========================================================================
-- 15_reference_schema.sql - External reference data (enrichment Phase 1).
--
-- This script is deliberately separate from 10_schema.sql.  Reference data is
-- loaded on demand by reference.py, not on every Bronze -> Silver -> Gold
-- cycle, because re-reading the 25 MB Marine Regions shapefile every minute
-- would be wasteful and pointless.
--
-- Phase 1 does NOT change the Gold model.  It only adds:
--
--   reference_dataset_metadata  provenance / lineage for every source file
--   silver_ports                Upply seaports + UN/LOCODE supplement
--   silver_maritime_areas       Marine Regions EEZ + country union v4
--
-- The geometry column needs the DuckDB spatial extension; reference.py loads
-- it before running this script.
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- Source lineage.  One row per source dataset, plus one row for the combined
-- silver_ports table.  Upserted by reference.py after every successful load.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS reference_dataset_metadata (
    dataset_name      VARCHAR PRIMARY KEY,
    source            VARCHAR NOT NULL,
    source_url        VARCHAR,
    source_version    VARCHAR,
    source_files      VARCHAR,          -- JSON array of source paths
    file_hash         VARCHAR,          -- SHA-256 over the source file(s)
    file_size_bytes   BIGINT,
    license           VARCHAR,
    attribution       VARCHAR,
    crs               VARCHAR,
    row_count         BIGINT,
    downloaded_at     TIMESTAMP,        -- source-file timestamp (best effort)
    processed_at      TIMESTAMP,        -- when this loader ran
    validation_status VARCHAR,          -- PASS / WARN / FAIL
    validation_notes  VARCHAR,
    loaded_at         TIMESTAMP
);

-- ---------------------------------------------------------------------------
-- Silver ports.  Grain: one row per UN/LOCODE.
--
-- Source precedence: Upply is the primary source because its coordinates are
-- port-specific.  UN/LOCODE is a supplement for codes Upply does not carry
-- (notably SGSIN, which is the most common destination in the current data).
-- The `source` column keeps the provenance of every row.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver_ports (
    port_code      VARCHAR PRIMARY KEY,
    port_name      VARCHAR,
    country_code   VARCHAR,
    zone_code      VARCHAR,
    latitude       DOUBLE NOT NULL,
    longitude      DOUBLE NOT NULL,
    source         VARCHAR NOT NULL,    -- 'upply' | 'unlocode'
    source_version VARCHAR,
    source_file    VARCHAR,
    loaded_at      TIMESTAMP,
    CHECK (regexp_matches(port_code, '^[A-Z]{2}[A-Z0-9]{3}$')),
    CHECK (latitude  BETWEEN -90.0  AND 90.0),
    CHECK (longitude BETWEEN -180.0 AND 180.0)
);

-- ---------------------------------------------------------------------------
-- Silver maritime areas.  Grain: one row per Marine Regions "UNION" feature.
--
-- The source is the union of the ESRI country shapefile and the EEZs, version
-- 4 (2024-10).  It is NOT a legal classification of territorial sea / EEZ /
-- high seas, so the neutral `maritime_area` name is used throughout.
--
-- `source_area_id` preserves MRGID_EEZ where the source provides it.  The 42
-- landlocked-country features have no MRGID_EEZ, so their OGC_FID is used as a
-- stable fallback.  The full geometry stays here; Gold only needs the key.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver_maritime_areas (
    source_area_id VARCHAR PRIMARY KEY,
    area_name      VARCHAR NOT NULL,    -- source UNION name
    ogc_fid        BIGINT,
    mrgid_eez      BIGINT,
    territory_name VARCHAR,             -- TERRITORY1
    territory_iso3 VARCHAR,             -- ISO_TER1 (NULL for 35 features)
    sovereign_name VARCHAR,             -- SOVEREIGN1
    sovereign_iso3 VARCHAR,             -- ISO_SOV1
    pol_type       VARCHAR,             -- Union EEZ and country | Landlocked country | ...
    area_km2       BIGINT,
    centroid_lat   DOUBLE,              -- Y_1
    centroid_lon   DOUBLE,              -- x_1
    geometry       GEOMETRY('EPSG:4326'),
    source         VARCHAR NOT NULL,
    source_version VARCHAR,
    source_file    VARCHAR,
    loaded_at      TIMESTAMP,
    CHECK (geometry IS NOT NULL)
);

-- Point-in-polygon in Phase 5 benefits from a spatial index.  The table is
-- refreshed with DELETE + INSERT (not DROP), so this index survives reloads.
CREATE INDEX IF NOT EXISTS idx_silver_maritime_areas_geom
    ON silver_maritime_areas USING RTREE (geometry);
