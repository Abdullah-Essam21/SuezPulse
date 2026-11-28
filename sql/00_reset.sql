-- ===========================================================================
-- 00_reset.sql - Destructive reset used by `transform.py --full-refresh`.
-- Drops every Silver/Gold object AND the watermarks, so the next run
-- reprocesses the Bronze layer from the beginning.
--
-- Order matters: a table referenced by a FOREIGN KEY must not be dropped before
-- the tables that reference it, so the fact tables are dropped first, then the
-- dimensions, then Silver.
-- ===========================================================================

-- Facts first (they reference the dimensions).
DROP TABLE IF EXISTS fact_daily_vessel_activity;
DROP TABLE IF EXISTS fact_port_calls;
DROP TABLE IF EXISTS fact_vessel_activity;
DROP TABLE IF EXISTS fact_voyage_updates;
DROP TABLE IF EXISTS fact_position_reports;

-- Dimensions.
DROP TABLE IF EXISTS dim_aid_to_navigation;
DROP TABLE IF EXISTS dim_date;
DROP TABLE IF EXISTS dim_maritime_area;
DROP TABLE IF EXISTS dim_port;
DROP TABLE IF EXISTS dim_vessel;

-- Silver.
DROP TABLE IF EXISTS silver_aids_to_navigation;
DROP TABLE IF EXISTS silver_class_b_static;
DROP TABLE IF EXISTS silver_class_b_positions;
DROP TABLE IF EXISTS silver_ship_static;
DROP TABLE IF EXISTS silver_position_reports;

-- Watermarks and key generators.
DROP TABLE IF EXISTS transform_state;
DROP SEQUENCE IF EXISTS seq_fact_port_calls;
DROP SEQUENCE IF EXISTS seq_fact_vessel_activity;
DROP SEQUENCE IF EXISTS seq_fact_voyage_updates;
DROP SEQUENCE IF EXISTS seq_fact_position_reports;
DROP SEQUENCE IF EXISTS seq_dim_port;
DROP SEQUENCE IF EXISTS seq_dim_maritime_area;
