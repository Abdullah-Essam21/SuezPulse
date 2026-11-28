-- ===========================================================================
-- 16_reference_ports.sql - Load silver_ports (enrichment Phase 1).
--
-- Full refresh: DELETE + INSERT, inside the caller's transaction.  A failure
-- rolls back to the previous reference snapshot.
--
-- Sources:
--   1. Upply global seaports (primary; port-specific coordinates)
--   2. UN/LOCODE CodeList parts (supplement; adds codes Upply misses, e.g.
--      SGSIN).  Only rows whose function code starts with '1' (port) and whose
--      coordinates parse as DDMMN DDDMME are kept.
--
-- Upply wins on a code collision, so every row has exactly one source.
-- ===========================================================================

DELETE FROM silver_ports;

-- ---------------------------------------------------------------------------
-- 1. Upply
-- ---------------------------------------------------------------------------
INSERT INTO silver_ports
    (port_code, port_name, country_code, zone_code,
     latitude, longitude, source, source_version, source_file, loaded_at)
WITH upply AS (
    SELECT
        upper(trim(code))                       AS port_code,
        nullif(trim(name), '')                  AS port_name,
        upper(trim(country_code))               AS country_code,
        nullif(trim(zone_code), '')             AS zone_code,
        TRY_CAST(latitude  AS DOUBLE)           AS latitude,
        TRY_CAST(longitude AS DOUBLE)           AS longitude,
        'upply'                                 AS source,
        {{UPPLY_VERSION}}                       AS source_version,
        {{UPPLY_CSV}}                           AS source_file,
        CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP) AS loaded_at
    FROM read_csv(
        {{UPPLY_CSV}},
        delim = ';',
        header = true,
        all_varchar = true
    )
    WHERE code IS NOT NULL AND trim(code) <> ''
      AND TRY_CAST(latitude  AS DOUBLE) BETWEEN -90.0  AND 90.0
      AND TRY_CAST(longitude AS DOUBLE) BETWEEN -180.0 AND 180.0
),
upply_dedup AS (
    SELECT *
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY port_code
                ORDER BY (port_name IS NULL), port_name, source_file
            ) AS rn
        FROM upply
    )
    WHERE rn = 1
)
SELECT
    port_code, port_name, country_code, zone_code,
    latitude, longitude, source, source_version, source_file, loaded_at
FROM upply_dedup;

-- ---------------------------------------------------------------------------
-- 2. UN/LOCODE supplement
--
-- UN/LOCODE rows are 12 positional columns:
--   change, country, location, name, name_ascii, subdivision,
--   function, status, date, iata, coordinates, remarks
--
-- `function` uses digit positions; the first digit is '1' for a port.
-- `coordinates` is DDMMN DDDMME (e.g. 0117N 10351E = 1.2833, 103.85).
-- ---------------------------------------------------------------------------
INSERT INTO silver_ports
    (port_code, port_name, country_code, zone_code,
     latitude, longitude, source, source_version, source_file, loaded_at)
WITH unlocode_raw AS (
    SELECT
        upper(trim(country)) || upper(trim(location)) AS port_code,
        nullif(trim(name), '')                        AS port_name,
        upper(trim(country))                          AS country_code,
        CAST(NULL AS VARCHAR)                         AS zone_code,
        regexp_extract(coordinates, '^([0-9]{4})([NS]) ([0-9]{5})([EW])$', 1) AS lat_digits,
        regexp_extract(coordinates, '^([0-9]{4})([NS]) ([0-9]{5})([EW])$', 2) AS lat_hem,
        regexp_extract(coordinates, '^([0-9]{4})([NS]) ([0-9]{5})([EW])$', 3) AS lon_digits,
        regexp_extract(coordinates, '^([0-9]{4})([NS]) ([0-9]{5})([EW])$', 4) AS lon_hem,
        filename                                      AS source_file
    FROM read_csv(
        {{UNLOCODE_GLOB}},
        header = false,
        all_varchar = true,
        ignore_errors = true,
        filename = true,
        columns = {
            'change':       'VARCHAR',
            'country':      'VARCHAR',
            'location':     'VARCHAR',
            'name':         'VARCHAR',
            'name_ascii':   'VARCHAR',
            'subdivision':  'VARCHAR',
            'function':     'VARCHAR',
            'status':       'VARCHAR',
            'date':         'VARCHAR',
            'iata':         'VARCHAR',
            'coordinates':  'VARCHAR',
            'remarks':      'VARCHAR'
        }
    )
    WHERE country IS NOT NULL AND trim(country) <> ''
      AND location IS NOT NULL AND trim(location) <> ''
      AND substr(function, 1, 1) = '1'
      AND regexp_matches(coordinates, '^[0-9]{4}[NS] [0-9]{5}[EW]$')
),
unlocode AS (
    SELECT
        port_code,
        port_name,
        country_code,
        zone_code,
        (CAST(substr(lat_digits, 1, 2) AS DOUBLE)
            + CAST(substr(lat_digits, 3, 2) AS DOUBLE) / 60.0)
            * CASE WHEN lat_hem = 'S' THEN -1 ELSE 1 END AS latitude,
        (CAST(substr(lon_digits, 1, 3) AS DOUBLE)
            + CAST(substr(lon_digits, 4, 2) AS DOUBLE) / 60.0)
            * CASE WHEN lon_hem = 'W' THEN -1 ELSE 1 END AS longitude,
        'unlocode'                                     AS source,
        {{UNLOCODE_VERSION}}                           AS source_version,
        source_file,
        CAST(CURRENT_TIMESTAMP AT TIME ZONE 'UTC' AS TIMESTAMP) AS loaded_at
    FROM unlocode_raw
),
unlocode_dedup AS (
    SELECT *
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY port_code
                ORDER BY (port_name IS NULL), port_name, source_file
            ) AS rn
        FROM unlocode
    )
    WHERE rn = 1
)
SELECT
    port_code, port_name, country_code, zone_code,
    latitude, longitude, source, source_version, source_file, loaded_at
FROM unlocode_dedup
WHERE port_code NOT IN (
    SELECT port_code FROM silver_ports WHERE source = 'upply'
);
