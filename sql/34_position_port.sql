-- ===========================================================================
-- 34_position_port.sql - Phase 7 port proximity observation.
--
-- For every position fact listed in the temp table _port_scope, find the
-- nearest known port inside the configurable detection radius and write the
-- lower-level spatial observation:
--
--     port_key             nearest port inside the radius (NULL outside)
--     distance_to_port_nm  great-circle distance to that port (NULL outside)
--     within_port_radius   TRUE when a port is inside the radius, else FALSE
--
-- This step deliberately does NOT create a port call.  Being near a port is
-- weak evidence; 35_port_calls.sql turns a sequence of these observations into
-- a visit (entry, continuous presence, dwell, departure).
--
-- SCOPE
--   * a normal incremental run scopes the facts inserted in this run
--     (_position_candidates, left by 30_gold_load.sql);
--   * the one-time backfill, a radius change, or a port-reference reload scopes
--     every fact.
--
-- MATCHING
--   A bounding box in degrees first narrows the 14k-row dim_port to the few
--   ports near the fact; the exact great-circle distance is then computed with
--   the same Haversine formula used by Phase 4.  The nearest port wins, with
--   port_key as a deterministic tie-break.  Ports outside the radius are
--   ignored, so a fact far from every port gets NULL/FALSE rather than a
--   misleading "nearest port 300 nm away".
--
--   Invalid or missing coordinates never become a match.  Scoped facts
--   without a match are explicitly reset, which also clears a stale key when
--   the radius shrinks or the port reference removes a port.
--
-- The original AIS measurements are never modified.
-- ===========================================================================

DROP TABLE IF EXISTS _position_port_matches;

CREATE OR REPLACE TEMP TABLE _position_port_matches AS
WITH valid_points AS (
    SELECT
        f.report_id,
        f.latitude,
        f.longitude
    FROM fact_position_reports f
    WHERE f.report_id IN (SELECT report_id FROM _port_scope)
      AND f.latitude  BETWEEN -90.0  AND 90.0
      AND f.longitude BETWEEN -180.0 AND 180.0
),
candidate_ports AS (
    SELECT
        p.report_id,
        d.port_key,
        2.0 * 3440.065 * asin(least(1.0, sqrt(
            power(sin(radians(d.latitude - p.latitude) / 2.0), 2)
            + cos(radians(p.latitude)) * cos(radians(d.latitude))
              * power(sin(radians(d.longitude - p.longitude) / 2.0), 2)
        ))) AS distance_nm
    FROM valid_points p
    CROSS JOIN (
        SELECT port_radius_nm FROM _run
    ) r
    JOIN dim_port d
      ON d.is_current
     -- Conservative degree box: one degree of latitude is ~60 nm.  The
     -- longitude span grows towards the poles; the 1e-6 guard keeps the
     -- divisor safe at the poles.  The box only removes impossible candidates,
     -- the exact distance below is the real test.
     AND abs(d.latitude - p.latitude) <= r.port_radius_nm / 60.0
     AND least(
             abs(d.longitude - p.longitude),
             360.0 - abs(d.longitude - p.longitude)
         ) <= r.port_radius_nm
              / (60.0 * greatest(cos(radians(p.latitude)), 1e-6))
),
ranked AS (
    SELECT
        c.report_id,
        c.port_key,
        c.distance_nm,
        ROW_NUMBER() OVER (
            PARTITION BY c.report_id
            ORDER BY c.distance_nm ASC, c.port_key ASC
        ) AS rn
    FROM candidate_ports c
    CROSS JOIN (
        SELECT port_radius_nm FROM _run
    ) r
    WHERE c.distance_nm <= r.port_radius_nm
)
SELECT report_id, port_key, distance_nm
FROM ranked
WHERE rn = 1;

-- Assign the deterministic nearest match.
UPDATE fact_position_reports AS f
SET port_key            = m.port_key,
    distance_to_port_nm = m.distance_nm,
    within_port_radius  = TRUE
FROM _position_port_matches AS m
WHERE f.report_id = m.report_id;

-- Any scoped fact without a match (outside every radius, invalid coordinate,
-- or a stale match after the radius shrank) is explicitly reset.
UPDATE fact_position_reports AS f
SET port_key            = NULL,
    distance_to_port_nm = NULL,
    within_port_radius  = FALSE
WHERE f.report_id IN (SELECT report_id FROM _port_scope)
  AND NOT EXISTS (
      SELECT 1
      FROM _position_port_matches m
      WHERE m.report_id = f.report_id
  );

DROP TABLE IF EXISTS _position_port_matches;
DROP TABLE IF EXISTS _port_scope;
