# Enrichment implementation record

This document records the implementation of
[`AIS Enrichment Pipeline Specification.md`](AIS%20Enrichment%20Pipeline%20Specification.md)
phase by phase. Phases 1–10 are complete. The post-Phase-10 production-hardening
work is recorded in §11.14 (Phase 2, port semantics), §15 (Phase 3, daemon
robustness), §16 (Phase 4, reference freshness), §17 (Phase 5, retention and
maintenance) and §18 (Phase 6, long-run validation).

> **Simplification note.** The Phase 5 maintenance CLI (`maintenance.py`), the
> Phase 6 soak harness (`soak.py`, `tests/test_soak.py`,
> `docs/SOAK_RUNBOOK.md`), `reset_data.py`, the Phase 9 quality audit
> (`quality.py`, `tests/test_quality.py`) and the Phase 10 analytics report
> (`analytics.py`, `tests/test_analytics.py`) were removed in a later cleanup.
> Their sections are retained as the historical design record.

## Phase status

| Phase | Scope | Status |
|---|---|---|
| 1 | External reference ingestion (`silver_ports`, `silver_maritime_areas`) | **Complete** |
| 2 | `dim_port` | **Complete** |
| 3 | `dim_maritime_area` | **Complete** |
| 4 | Position movement enrichment | **Complete** |
| 5 | Maritime spatial enrichment | **Complete** |
| 6 | Vessel activity segmentation | **Complete** |
| 7 | Port detection and port calls | **Complete** |
| 8 | Daily aggregation + `dim_date` | **Complete** |
| 9 | Data quality and testing | **Complete** |
| 10 | Analytical validation | **Complete** |

Phase 1 left the Gold model unchanged. Phase 2 added `dim_port` and Phase 3
added `dim_maritime_area`; both are reference dimensions. Phase 4 enriches the
existing `fact_position_reports` fact with derived movement metrics and leaves
the original AIS measurements untouched. Phase 5 assigns `maritime_area_key` to
the same facts with a point-in-polygon match against the Silver geometry.
Phase 6 adds `fact_vessel_activity`, which groups consecutive observations into
derived movement/activity segments. Phase 7 adds `fact_port_calls` and the
per-position port proximity columns. Phase 8 adds the locally generated
`dim_date` dimension and `fact_daily_vessel_activity`, which rolls the position,
activity and call evidence up to one row per vessel-day. Phase 9 adds a
read-only, warehouse-wide quality audit that runs the cross-cutting integrity
checks over the finished star schema. Phase 10 adds a read-only analytical
validation report that answers the specification's vessel-movement, traffic,
port, voyage and data-quality questions against the finished model.

---

## 1. Specification audit

The specification was written before the source files were inspected. These are
the corrections and decisions that came out of the audit.

### 1.1 Upply alone is not enough for the current data

The spec assumes Upply covers the ports that appear in AIS destinations. It does
not cover `SGSIN`, which is the most common destination in the current data,
and it also misses other major ports.

Decision: `silver_ports` is loaded from **Upply plus a narrow UN/LOCODE
supplement**. Upply remains the primary source and wins every code collision.
The `source` column records `upply` or `unlocode` per row.

Measured effect on the current 61 distinct destinations:

| Port source | Exact destination matches |
|---|---|
| Upply only | 5 / 61 (8%) |
| Upply + UN/LOCODE | 19 / 61 (31%) |

This is an exact-match count only; Phase 2 adds name/field normalization in
`dim_port`, while destination matching statuses remain for a later phase.

### 1.2 Marine Regions file and size

The local product is `EEZ_land_union_v4_202410`, not a file literally named
"Marine and land zones v4". It contains 328 features and is about 25.4 MiB
(26,658,628 bytes including sidecars), larger than the spec's 18.3 MB estimate.
The geometry is EPSG:4326 and all 328 geometries are valid after
`ST_MakeValid` fallback.

Feature composition:

| `POL_TYPE` | Features |
|---|---|
| Union EEZ and country | 234 |
| Landlocked country | 41 |
| Overlapping claim | 32 |
| Joint regime (EEZ) | 21 |

The product is a union of country boundaries and EEZs. It is **not** a legal
classification of territorial sea, contiguous zone, internal waters, EEZ or high
seas, so the neutral term `maritime_area` is used everywhere.

### 1.3 Missing source identifiers

`MRGID_EEZ` is NULL for 42 features (mostly landlocked countries). The source
`UNION` name is unique across all 328 features, so `source_area_id` uses
`UNION:<name>` as a stable fallback for those rows. `ISO_TER1` is NULL for 35
features and is preserved as NULL rather than invented.

### 1.4 DuckDB spatial extension and CRS persistence

`silver_maritime_areas` needs the DuckDB `spatial` extension. `reference.py`
loads it and installs it once on the first `--load`; later runs only load it.

The schema declares `geometry GEOMETRY('EPSG:4326')` so point-in-polygon
operations carry the correct CRS within a session. DuckDB's spatial extension
does **not** persist that CRS annotation across connections: after reopening
the database, `ST_CRS(geometry)` returns NULL even though the coordinates are
still EPSG:4326. Validation therefore accepts the source shapefile CRS
(`EPSG:4326`) as a fallback, and records it in
`reference_dataset_metadata.crs`.

### 1.5 Reference loading is not part of the minute-by-minute transform

The Bronze -> Silver -> Gold cycle runs every minute. Re-reading the 25 MB
shapefile on every cycle would be wasteful. Reference loading is a separate CLI
(`reference.py`) with a SHA-256 skip: if the source files have not changed, the
table is left alone.

`sql/00_reset.sql` does not drop the reference tables, so
`transform.py --full-refresh` preserves them.

### 1.6 Out of scope, as before

AtoN ingestion, write-only Silver columns, the migration block, weather, and
every Phase 2+ object remain out of scope for this phase.

---

## 2. Phase 1 deliverables

### 2.1 New files

| File | Purpose |
|---|---|
| `reference.py` | CLI loader/validator for the reference datasets |
| `sql/15_reference_schema.sql` | metadata, ports and maritime-area tables |
| `sql/16_reference_ports.sql` | Upply + UN/LOCODE load and dedup |
| `sql/17_reference_areas.sql` | Marine Regions load |
| `tests/test_reference.py` | offline tests for loading, dedup, validation and skip |
| `datasets/README.md` | provenance, licenses, checksums and dataset notes |
| `docs/ENRICHMENT.md` | this record |

### 2.2 Changed files

| File | Change |
|---|---|
| `settings.py` | default paths for the three source datasets |
| `README.md` | Phase 1 commands and reference-data section |
| `.env.example` | reference path variables and spatial-extension note |

### 2.3 Tables

`reference_dataset_metadata` — one row per source dataset plus one row for the
combined `silver_ports`. Records source URL, version, source files, SHA-256,
size, license, attribution, CRS, row count, download/process timestamps and
validation status.

`silver_ports` — grain: one row per UN/LOCODE.

| Column | Notes |
|---|---|
| `port_code` | primary key, validated as `^[A-Z]{2}[A-Z0-9]{3}$` |
| `port_name` | source name |
| `country_code` | ISO-style country code from the source |
| `zone_code` | Upply zone (NULL for UN/LOCODE rows) |
| `latitude`, `longitude` | decimal degrees, range-checked |
| `source` | `upply` or `unlocode` |
| `source_version` | `sha256:<prefix>` of the source file(s) |
| `source_file` | source path |
| `loaded_at` | UTC load timestamp |

`silver_maritime_areas` — grain: one row per Marine Regions UNION feature.

| Column | Notes |
|---|---|
| `source_area_id` | `MRGID_EEZ` or `UNION:<name>` fallback |
| `area_name` | source `UNION` name |
| `ogc_fid`, `mrgid_eez` | source identifiers |
| `territory_name`, `territory_iso3` | `TERRITORY1`, `ISO_TER1` |
| `sovereign_name`, `sovereign_iso3` | `SOVEREIGN1`, `ISO_SOV1` |
| `pol_type` | source `POL_TYPE` |
| `area_km2` | source `AREA_KM2` |
| `centroid_lat`, `centroid_lon` | source `Y_1`, `x_1` |
| `geometry` | `GEOMETRY('EPSG:4326')`, valid, with RTREE index |
| `source`, `source_version`, `source_file`, `loaded_at` | lineage |

### 2.4 Commands

```bat
:: first time, or after replacing a source file
python reference.py --load

:: validate the existing tables without writing anything
python reference.py --check

:: reload even when the source hash is unchanged
python reference.py --load --force

:: load one group only
python reference.py --load --only ports
python reference.py --load --only areas
```

The loader takes the warehouse write lock. Stop `ingest.py` first, or point
`--db` at a copy. `--check` opens the database read-only and never installs the
spatial extension.

Path overrides: `--upply-csv`, `--unlocode-glob`, `--areas-shp`, or the
environment variables `AIS_UPPLY_PORTS_CSV`, `AIS_UNLOCODE_GLOB`,
`AIS_MARITIME_AREAS_SHP`.

### 2.5 Load behaviour

- One transaction per `--load`; a failure rolls back to the previous snapshot.
- `DELETE` + `INSERT` full refresh; the RTREE index survives and is rebuilt
  after a bulk area reload (§16.2).
- SHA-256 over the sorted source files; unchanged files skip the table.
- Upply rows are deduplicated by `port_code`; UN/LOCODE rows are deduplicated
  by `port_code` and then excluded when the code already exists from Upply.
- Only UN/LOCODE rows with `substr(function,1,1) = '1'` and parseable
  `DDMMN DDDMME` coordinates are loaded.
- Metadata is upserted only after validation.

---

## 3. Validation results

Run against a copy of the live warehouse (`data/maritime_prod.duckdb`) before
touching production.

### 3.1 Ports — PASS

```
rows=14816 (upply=14269, unlocode=547)
duplicate_codes=0
missing_names=0
missing_coords=0
invalid_coords=0
invalid_codes=0
duplicate_coordinate_groups=314
```

`duplicate_coordinate_groups` counts distinct coordinate pairs shared by more
than one code. This is expected: different UN/LOCODEs can describe terminals or
facilities at the same port, and Upply sometimes uses one coordinate for
several codes. It is reported but is not a failure.

Coverage checks:

- `SGSIN` is present as `unlocode`, 1.2833 / 103.85.
- Singapore-area terminals include `SGTPG` (Tanjong Pagar), `SGSEB` (Pulau
  Sebarok), `SGPUB` (Pulau Bukom), `SGPAP` (Pasir Panjang) and `SGKEP`
  (Keppel), alongside Upply's `SGBKM` (Bukit Merah Estate).
- `MYPKG`, `INNSA` and `BRRIO` remain available from Upply.

### 3.2 Maritime areas — PASS

```
rows=328
duplicate_ids=0
missing_ids=0
empty_geoms=0
invalid_geoms=0
crs=EPSG:4326 (source fallback; stored_crs=None after reopen)
pol_types={"Joint regime (EEZ)": 21, "Landlocked country": 41,
           "Overlapping claim": 32, "Union EEZ and country": 234}
```

A point-in-polygon check at Singapore (1.28, 103.85) returns exactly
`Singapore / Union EEZ and country`. Antimeridian features (Fiji, New Zealand,
Russia/Bering) also match correctly.

### 3.3 Existing pipeline unchanged

Before and after the reference load on the copy:

| Table | Count |
|---|---|
| `silver_position_reports` | 316 |
| `fact_position_reports` | 317 |
| `dim_vessel` | 128 |

No Gold table or column was added or altered.

### 3.4 Live warehouse load

After the copy tests passed, the loader was run against the live warehouse:

```bat
python reference.py --load
python reference.py --check
```

Both tables report **PASS**. Counts after the live load:

| Table | Count |
|---|---|
| `silver_ports` | 14,816 |
| `silver_maritime_areas` | 328 |
| `reference_dataset_metadata` | 4 |
| `raw_ais_stream` | 379 |
| `silver_position_reports` | 316 |
| `silver_ship_static` | 61 |
| `fact_position_reports` | 317 |
| `fact_voyage_updates` | 48 |
| `dim_vessel` | 128 |

`fact_position_reports` still has exactly its original 11 columns; no Gold
object was created or altered.

### 3.5 Tests

```bat
python -m unittest discover -s tests -v
```

17 tests pass: the 9 existing smoke tests plus 8 new reference tests covering
Upply/UN/LOCODE merging, source precedence, coordinate parsing, filtering,
deduplication, metadata, hash skip, force reload, MRGID/UNION keys, GeoJSON
source CRS, expected-CRS fallback and port validation warnings.

---

## 4. Known limitations

- The UN/LOCODE supplement is intentionally narrow: only port rows with usable
  coordinates. It is not a full UN/LOCODE loader.
- `downloaded_at` is the source file's modification time, not a guaranteed
  download timestamp. `processed_at` and `loaded_at` are exact.
- Duplicate coordinates are reported, not treated as an error.
- The CRS annotation is not persisted across DuckDB connections; validation
  uses the source shapefile CRS as the fallback and stores it in metadata.
- The reference tables are not published to the serving artifact yet. They are
  warehouse reference data; Phase 2/3 will expose the Gold dimensions.

---

## 5. Phase 1 acceptance checklist

- [x] Upply source stored under `datasets/` with provenance.
- [x] UN/LOCODE supplement stored and documented.
- [x] Marine Regions v4 source stored with license and citation.
- [x] `silver_ports` created and loaded.
- [x] `silver_maritime_areas` created and loaded.
- [x] Source metadata recorded, including hash and CRS.
- [x] Coordinate system validated (EPSG:4326).
- [x] Geometry validated (all 328 valid).
- [x] Port quality checks pass.
- [x] Maritime-area quality checks pass.
- [x] Hash-based skip verified.
- [x] Gold model unchanged.
- [x] Offline tests added and passing.

---

## 6. Phase 2 — `dim_port`

Phase 2 turns the `silver_ports` reference table into a Gold port dimension. It
adds one table and nothing else: no new fact columns, no change to
`dim_vessel`, `fact_position_reports` or `fact_voyage_updates`.

### 6.1 New and changed files

| File | Change |
|---|---|
| `sql/25_port_dimension.sql` | **new** — normalize `silver_ports` and upsert/delete `dim_port` |
| `sql/10_schema.sql` | added `seq_dim_port` and the `dim_port` table |
| `sql/00_reset.sql` | `--full-refresh` now drops `dim_port` and `seq_dim_port` |
| `transform.py` | runs `25_port_dimension.sql`, adds `validate_dim_port()`, counts and reports `dim_port` |
| `publish.py` | `dim_port` added to `SERVING_TABLES` |
| `tests/test_port_dimension.py` | **new** — 8 offline tests |
| `docs/STAR_SCHEMA.md`, `README.md` | document the new dimension |

### 6.2 Schema

`dim_port` — grain: one row per current UN/LOCODE.

| Column | Type | Notes |
|---|---|---|
| `port_key` | BIGINT | primary key, `nextval('seq_dim_port')` |
| `port_code` | VARCHAR | `NOT NULL UNIQUE`, checked `^[A-Z]{2}[A-Z0-9]{3}$` |
| `port_name` | VARCHAR | whitespace-collapsed, NULL if empty |
| `country_code` | VARCHAR | upper-cased, NULL if empty |
| `zone_code` | VARCHAR | trimmed, NULL if empty |
| `latitude` | DOUBLE | `NOT NULL`, checked −90..90 |
| `longitude` | DOUBLE | `NOT NULL`, checked −180..180 |
| `source` | VARCHAR | `NOT NULL`, `upply` or `unlocode` |
| `source_version` | VARCHAR | `sha256:<prefix>` |
| `source_loaded_at` | TIMESTAMP | when `silver_ports` was loaded |
| `effective_from` | TIMESTAMP | when the current value took effect |
| `effective_to` | TIMESTAMP | **always NULL** (Type 1 placeholder) |
| `is_current` | BOOLEAN | `NOT NULL DEFAULT TRUE` (Type 1 placeholder) |

### 6.3 Key strategy

- `port_key` is an internal surrogate key. It is assigned once per `port_code`
  and **preserved across incremental reloads**; only genuinely new codes get a
  new key.
- `port_code` is the natural/business key and is `UNIQUE`.
- `--full-refresh` reassigns keys because it drops the table and sequence. At
  Phase 2 no fact referenced `dim_port`; Phase 7 later added **logical**
  references (`fact_position_reports.port_key`, `fact_port_calls.port_key`).
  That remains safe because a full refresh rebuilds the dimension and the facts
  together, and the Phase 7 markers re-enrich when the reference changes.

### 6.4 Normalization and load behaviour

`sql/25_port_dimension.sql`:

1. Builds a temp table with `port_code`/`country_code` upper-cased and trimmed,
   `port_name` whitespace-collapsed, and empty strings turned into NULL.
2. `UPDATE`s only rows whose business attributes or source metadata actually
   changed, so the minute loop does not churn the table or its WAL.
3. `INSERT`s only codes that do not exist yet (`nextval` is evaluated only for
   those rows).
4. `DELETE`s codes that have disappeared from `silver_ports`, mirroring the
   current reference snapshot. An **empty** `silver_ports` never wipes the
   dimension.

`transform.py` runs this script **before** the Bronze check, so `dim_port` is
available even when `raw_ais_stream` is empty or absent.

### 6.5 Quality checks

`transform.validate_dim_port()` reports, on every transform:

| Check | Severity |
|---|---|
| duplicate `port_key` | FAIL |
| duplicate `port_code` | FAIL |
| invalid `port_code` format | FAIL |
| missing/invalid coordinates | FAIL |
| `is_current` not TRUE | FAIL |
| missing `port_name` | WARN |
| invalid `country_code` | WARN |
| duplicate coordinate groups | WARN |
| empty dimension | WARN |

The result is logged and returned as `port_quality` in the transform result.

### 6.6 Validation results

Run against a copy of the live warehouse before touching production:

```
rows=14816 (upply=14269, unlocode=547)
duplicate_keys=0
duplicate_codes=0
invalid_codes=0
missing_coords=0
invalid_coords=0
missing_names=0
invalid_countries=0
inactive_rows=0
duplicate_coordinate_groups=314
status=WARN
```

The only WARN is the expected 314 duplicate coordinate groups — different
UN/LOCODEs (terminals/facilities) sharing one port coordinate. It is reported,
not treated as a failure.

Both incremental and `--full-refresh` produce `dim_port = 14,816`. Gold counts
are unchanged:

| Table | Before / After |
|---|---|
| `fact_position_reports` | 317 |
| `fact_voyage_updates` | 48 |
| `dim_vessel` | 128 |

`publish.py` writes `dim_port` to both the serving DuckDB and the Parquet
folder.

### 6.7 Tests

8 new tests in `tests/test_port_dimension.py`:

- normalized build (trim/case/whitespace/empty→NULL)
- stable keys; updates only touch changed rows; new codes get new keys
- removed ports are deleted; empty source does not wipe the dimension
- WARN on missing name / bad country
- empty dimension reported as WARN
- transform builds `dim_port` without Bronze
- transform builds `dim_port` with empty Bronze
- publish includes `dim_port`

Full suite: **25 tests pass** (9 smoke + 8 reference + 8 port).

### 6.8 Phase 2 acceptance checklist

- [x] `dim_port` schema and `seq_dim_port` created.
- [x] Built from `silver_ports` by `25_port_dimension.sql`.
- [x] Stable surrogate key; `port_code` unique.
- [x] Normalization applied.
- [x] Stale ports deleted; empty source safe.
- [x] Quality validation reported in the transform.
- [x] Included in the serving artifact (DuckDB + Parquet).
- [x] `--full-refresh` drops and rebuilds it.
- [x] Gold facts and `dim_vessel` unchanged.
- [x] 8 offline tests added; full suite passes.

---

## 7. Phase 3 — `dim_maritime_area`

Phase 3 turns the `silver_maritime_areas` reference table into a Gold
maritime-area dimension. It adds one table and nothing else: no new fact
columns, no change to `dim_vessel`, `fact_position_reports` or
`fact_voyage_updates`.

### 7.1 New and changed files

| File | Change |
|---|---|
| `sql/26_maritime_area_dimension.sql` | **new** — normalize `silver_maritime_areas` and upsert/delete `dim_maritime_area` |
| `sql/10_schema.sql` | added `seq_dim_maritime_area` and the `dim_maritime_area` table |
| `sql/00_reset.sql` | `--full-refresh` now drops `dim_maritime_area` and `seq_dim_maritime_area` |
| `transform.py` | runs `26_maritime_area_dimension.sql`, adds `validate_dim_maritime_area()`, counts and reports `dim_maritime_area` |
| `publish.py` | `dim_maritime_area` added to `SERVING_TABLES` |
| `tests/test_maritime_area_dimension.py` | **new** — 9 offline tests |
| `docs/STAR_SCHEMA.md`, `README.md` | document the new dimension |

### 7.2 Schema

`dim_maritime_area` — grain: one row per current Marine Regions UNION feature.

| Column | Type | Notes |
|---|---|---|
| `maritime_area_key` | BIGINT | primary key, `nextval('seq_dim_maritime_area')` |
| `source_area_id` | VARCHAR | `NOT NULL UNIQUE`, `MRGID_EEZ` or `UNION:<name>` |
| `area_name` | VARCHAR | `NOT NULL`, whitespace-collapsed source `UNION` name |
| `country_code` | VARCHAR | ISO 3166-1 **alpha-3** (`ISO_TER1`), NULL for 35 features |
| `territory_name` | VARCHAR | source `TERRITORY1` |
| `sovereign_name` | VARCHAR | source `SOVEREIGN1` |
| `sovereign_iso3` | VARCHAR | source `ISO_SOV1` |
| `pol_type` | VARCHAR | source `POL_TYPE` |
| `area_km2` | BIGINT | source `AREA_KM2`, checked ≥ 0 |
| `centroid_lat` / `centroid_lon` | DOUBLE | source `Y_1` / `x_1`, range-checked |
| `source` | VARCHAR | `NOT NULL`, `marine_regions` |
| `source_version` | VARCHAR | `eez_land_union_v4_202410+sha256:<prefix>` |
| `source_loaded_at` | TIMESTAMP | when `silver_maritime_areas` was loaded |
| `effective_from` | TIMESTAMP | when the current value took effect |
| `effective_to` | TIMESTAMP | **always NULL** (Type 1 placeholder) |
| `is_current` | BOOLEAN | `NOT NULL DEFAULT TRUE` (Type 1 placeholder) |

**Geometry is deliberately not copied into Gold.** The polygon and its RTREE
index stay in `silver_maritime_areas`; Phase 5 point-in-polygon runs against
Silver, while the serving layer only needs the analytical key and descriptive
attributes.

### 7.3 Key strategy

- `maritime_area_key` is an internal surrogate key, assigned once per
  `source_area_id` and **preserved across incremental reloads**.
- `source_area_id` is the natural/business key and is `UNIQUE`. It is
  `MRGID_EEZ` where the source provides one, and `UNION:<name>` for the 42
  features (mostly landlocked countries) with no MRGID.
- `--full-refresh` reassigns keys because it drops the table and sequence. At
  Phase 3 no fact referenced `dim_maritime_area`; Phase 5 later added the
  logical `fact_position_reports.maritime_area_key` reference.

### 7.4 Normalization and load behaviour

`sql/26_maritime_area_dimension.sql`:

1. Builds a temp table with text trimmed, whitespace collapsed, ISO codes
   upper-cased, `source` lower-cased, and empty strings turned into NULL.
2. `UPDATE`s only rows whose attributes or source metadata actually changed.
3. `INSERT`s only `source_area_id`s that do not exist yet (`nextval` is
   evaluated only for those rows).
4. `DELETE`s areas that have disappeared from `silver_maritime_areas`,
   mirroring the current snapshot. An **empty** source never wipes the
   dimension.

`transform.py` runs this script **before** the Bronze check, so
`dim_maritime_area` is available even when `raw_ais_stream` is empty or absent.

### 7.5 Geometry and spatial coverage

Spatial coverage is validated in two ways:

1. **Set coverage** — `validate_dim_maritime_area()` compares the dimension to
   `silver_maritime_areas` and reports `missing_from_dim` (a source feature not
   represented) and `extra_in_dim` (a dimension row with no source). Both are
   hard failures when the source is non-empty.
2. **Point-in-polygon spot check** — against `silver_maritime_areas` with the
   spatial extension loaded. Six known coordinates each matched exactly one
   area:

   | Point | Matched area |
   |---|---|
   | 1.2833, 103.85 | Singapore |
   | 19.03, 72.8 | India |
   | −22.88, −43.23 | Brazil |
   | −17.7, 178.0 | Fiji |
   | −41.0, 174.0 | New Zealand |
   | −80.0, 0.0 | Antarctica |

### 7.6 Quality checks

`transform.validate_dim_maritime_area()` reports, on every transform:

| Check | Severity |
|---|---|
| duplicate `maritime_area_key` | FAIL |
| duplicate `source_area_id` | FAIL |
| missing/empty `source_area_id` | FAIL |
| invalid centroid coordinates | FAIL |
| negative `area_km2` | FAIL |
| `is_current` not TRUE | FAIL |
| source feature missing from the dimension | FAIL |
| dimension row with no source feature | FAIL |
| missing `area_name` | WARN |
| invalid `country_code` (not 3 letters) | WARN |
| empty dimension | WARN |

The result is logged and returned as `maritime_area_quality` in the transform
result.

### 7.7 Validation results

Run against a copy of the live warehouse before touching production:

```
rows=328; source_rows=328
duplicate_keys=0; duplicate_ids=0; missing_ids=0
missing_names=0; invalid_countries=0
invalid_lat=0; invalid_lon=0; invalid_area=0
inactive_rows=0; missing_from_dim=0; extra_in_dim=0
pol_types={"Joint regime (EEZ)": 21, "Landlocked country": 41,
           "Overlapping claim": 32, "Union EEZ and country": 234}
status=PASS
```

Key stability: a second transform left all 328 keys unchanged
(`dim_maritime_area` delta 0). `--full-refresh` rebuilt 328 rows. Gold counts
were unchanged:

| Table | Before / After |
|---|---|
| `fact_position_reports` | 317 |
| `fact_voyage_updates` | 48 |
| `dim_vessel` | 128 |

`publish.py` wrote `dim_maritime_area` to both the serving DuckDB (328 rows)
and the Parquet folder (`dim_maritime_area.parquet`, 26,652 bytes).

### 7.8 Live warehouse load

After the copy tests passed, `transform.py` was run against the live
warehouse:

```bat
python transform.py --db data/maritime_prod.duckdb
```

`dim_maritime_area` reports **PASS** with 328 rows, `missing_from_dim=0` and
`extra_in_dim=0`. Counts after the live run:

| Table | Count |
|---|---|
| `silver_ports` | 14,816 |
| `silver_maritime_areas` | 328 |
| `dim_port` | 14,816 |
| `dim_maritime_area` | 328 |
| `raw_ais_stream` | 379 |
| `silver_position_reports` | 316 |
| `silver_ship_static` | 61 |
| `fact_position_reports` | 317 |
| `fact_voyage_updates` | 48 |
| `dim_vessel` | 128 |

### 7.9 Tests

9 new tests in `tests/test_maritime_area_dimension.py`:

- normalized build (trim/case/whitespace/empty→NULL)
- stable keys; updates only touch changed rows; new ids get new keys
- removed areas are deleted; empty source does not wipe the dimension
- WARN on missing name / bad country
- empty dimension reported as WARN
- coverage gap (source feature missing from the dimension) reported as FAIL
- transform builds `dim_maritime_area` without Bronze
- transform builds `dim_maritime_area` with empty Bronze
- publish includes `dim_maritime_area`

Full suite: **34 tests pass** (9 smoke + 8 reference + 8 port + 9 area).

### 7.10 Phase 3 acceptance checklist

- [x] Source area identifier identified (`MRGID_EEZ` / `UNION:<name>`).
- [x] Relevant attributes normalized.
- [x] `maritime_area_key` generated and stable.
- [x] `dim_maritime_area` created.
- [x] Marine Regions source/version metadata preserved.
- [x] Spatial coverage validated (set coverage + point-in-polygon).
- [x] Geometry kept in Silver; Gold keeps the key and attributes.
- [x] Stale areas deleted; empty source safe.
- [x] Quality validation reported in the transform.
- [x] Included in the serving artifact (DuckDB + Parquet).
- [x] `--full-refresh` drops and rebuilds it.
- [x] Gold facts and `dim_vessel` unchanged.
- [x] 9 offline tests added; full suite passes.

---

## 8. Phase 4 — Position movement enrichment

Phase 4 adds ten derived columns to `fact_position_reports`. It creates no new
table and does not change `dim_vessel`, `dim_port`, `dim_maritime_area`,
`fact_voyage_updates` or any Silver table.

### 8.1 New and changed files

| File | Change |
|---|---|
| `sql/31_position_movement.sql` | **new** — scope-driven movement recompute |
| `sql/30_gold_load.sql` | step 3 stages candidates and records the affected MMSIs |
| `sql/10_schema.sql` | ten movement columns + `ALTER TABLE ... IF NOT EXISTS` migrations |
| `settings.py` | `DEFAULT_AIS_GAP_THRESHOLD_MINUTES`, `DEFAULT_AIS_MAX_PLAUSIBLE_SPEED_KNOTS` |
| `.env.example` | `AIS_GAP_THRESHOLD_MINUTES`, `AIS_MAX_PLAUSIBLE_SPEED_KNOTS` |
| `transform.py` | threshold resolution, movement step, one-time backfill, `validate_position_movement()` |
| `tests/test_position_movement.py` | **new** — 16 offline tests |
| `docs/STAR_SCHEMA.md`, `README.md` | document the new columns and configuration |

### 8.2 Schema

`fact_position_reports` gains ten nullable columns. They are appended after
`position_source`, and the `ALTER` migrations use the same order so an upgraded
database matches a freshly created one.

| Column | Type | Notes |
|---|---|---|
| `previous_timestamp_utc` | TIMESTAMP | previous accepted report for the same MMSI |
| `previous_latitude` | DOUBLE | |
| `previous_longitude` | DOUBLE | |
| `elapsed_seconds` | DOUBLE | `timestamp_utc - previous_timestamp_utc` |
| `distance_from_previous_nm` | DOUBLE | Haversine distance in nautical miles |
| `calculated_speed_knots` | DOUBLE | `distance / (elapsed_seconds / 3600)` |
| `speed_difference_knots` | DOUBLE | `calculated_speed_knots - speed_over_ground` |
| `course_change_degrees` | DOUBLE | signed shortest turn in `[-180, 180)` |
| `is_signal_gap` | BOOLEAN | elapsed time above the gap threshold |
| `is_invalid_movement` | BOOLEAN | impossible duration/jump/speed |

The first observation of each MMSI has `NULL` in all movement columns and
`FALSE` in both flags.

### 8.3 Formulas

- **Distance** — Haversine with an Earth radius of **3,440.065 nautical miles**.
  The `asin` argument is clamped to 1.0 to absorb floating-point round-off.
- **Elapsed time** — millisecond difference divided by 1000, so sub-second
  timestamps are preserved.
- **Calculated speed** — `distance_from_previous_nm / (elapsed_seconds / 3600)`.
  It is `NULL` when the elapsed time is zero or negative.
- **Speed difference** — derived speed minus the reported `speed_over_ground`.
  It is `NULL` when either value is unavailable.
- **Course change** — `((cog - previous_cog + 540) % 360) - 180`, which yields
  the signed shortest turn. A 350° → 10° turn is `+20`, and 10° → 350° is
  `-20`.
- **Signal gap** — `elapsed_seconds > AIS_GAP_THRESHOLD_MINUTES * 60`.
- **Invalid movement** — true when the elapsed time is negative, when a
  zero-time report jumps to a different position, or when the derived speed
  exceeds `AIS_MAX_PLAUSIBLE_SPEED_KNOTS`.

### 8.4 Incremental behaviour and one-time backfill

`30_gold_load.sql` step 3 now stages the deduplicated new candidates in
`_position_candidates`, inserts them, and records their MMSIs in
`_movement_scope`. `31_position_movement.sql` then recomputes the movement
columns for **every fact of those MMSIs** using `LAG` ordered by
`(timestamp_utc, report_id)`.

Recomputing the whole chain, rather than only the new rows, means a
late-arriving report also repairs the predecessor of the row that follows it.
The original AIS measurements are never updated — only the ten derived columns.

The first run against a database that already has facts takes the upgrade path:

- `before_fact_count > 0` and the `position_movement_v1` marker is absent →
  `_movement_scope` is populated with every MMSI and the full fact table is
  backfilled once.
- The marker is written to `transform_state` afterwards, so later runs only
  touch affected MMSIs.
- A `--full-refresh` drops the marker with the rest of `transform_state`; the
  rebuilt facts are computed as new rows and the marker is written again.

### 8.5 Configuration

| Variable | Default | Meaning |
|---|---|---|
| `AIS_GAP_THRESHOLD_MINUTES` | `30.0` | elapsed minutes above which `is_signal_gap` is true |
| `AIS_MAX_PLAUSIBLE_SPEED_KNOTS` | `60.0` | derived speed above which `is_invalid_movement` is true |

Both are resolved by `transform._movement_thresholds()` from an explicit
argument, then the environment, then the defaults in `settings.py`. Negative
gap thresholds and non-positive speed ceilings raise `ValueError`. The values
are written into the per-run `_run` temp table so the SQL never hard-codes them.

### 8.6 Quality checks

`transform.validate_position_movement()` runs after the movement step and is
returned as `movement_quality`.

| Check | Severity |
|---|---|
| negative `elapsed_seconds` | FAIL |
| elapsed time without a previous timestamp | FAIL |
| previous timestamp without an elapsed time | FAIL |
| previous timestamp without a distance | FAIL |
| missing calculated speed when elapsed > 0 and distance is known | FAIL |
| course change outside `[-180, 180)` | FAIL |
| `is_signal_gap` inconsistent with the threshold | FAIL |
| `is_invalid_movement` inconsistent with its formula | FAIL |
| first observation carrying movement values or a true flag | FAIL |
| `speed_difference_knots` inconsistent with its formula | FAIL |
| empty fact table | WARN |
| signal gaps / invalid movements present | informational only |

Signal gaps and invalid movements are analytical outputs, not defects, so they
are reported as counts and do not by themselves lower the status.

### 8.7 Validation results (copy)

Run against a copy of the live warehouse before touching production:

```
rows=317; first_observations=120; movement_rows=197
signal_gaps=0; invalid_movements=0
negative_elapsed=0; elapsed_without_previous=0; previous_without_elapsed=0
distance_missing=0; calculated_speed_missing=0
course_change_out_of_range=0; signal_gap_inconsistent=0
invalid_movement_inconsistent=0; first_observation_inconsistent=0
speed_difference_inconsistent=0
status=PASS
```

Observed ranges on the live snapshot: distance `0.000 .. 2.764 nm`, calculated
speed `0.000 .. 12.133 kn`, course change `-120.4 .. 144.4°`.

- A second transform left every movement value unchanged (idempotent).
- `--full-refresh` rebuilt 317 facts with movement quality **PASS**.
- Publish wrote `fact_position_reports` to both the serving DuckDB (317 rows)
  and Parquet (317 rows, 27,055 bytes); all ten movement columns are present
  and 197 rows have a predecessor.

### 8.8 Live warehouse load

After the copy tests passed, the transform was run against the live warehouse:

```bat
python transform.py --db data/maritime_prod.duckdb
```

The log reported `Backfilling position movement metrics for 317 existing
facts`, then movement quality **PASS**. Counts after the live run:

| Table | Count |
|---|---|
| `fact_position_reports` | 317 |
| `fact_voyage_updates` | 48 |
| `dim_vessel` | 128 |
| `dim_port` | 14,816 |
| `dim_maritime_area` | 328 |

`transform_state` now contains both `silver_gold` and `position_movement_v1`.

The live serving artifact was then refreshed with a one-off publish (not the
daemon):

```bat
python transform.py --db data/maritime_prod.duckdb --publish
```

Both `data/maritime_serving.duckdb` and `data/serving/fact_position_reports.parquet`
now contain 317 facts, all ten movement columns, and 197 rows with a
predecessor. The serving database also includes `dim_maritime_area` (328 rows)
from Phase 3.

### 8.9 Tests

16 new tests in `tests/test_position_movement.py`:

- first observation has no movement values and both flags false
- distance, elapsed time, calculated speed and speed difference
- signed shortest course change (350→10 and 10→350)
- signal gap at the default threshold
- custom gap and plausible-speed thresholds
- impossible jump flagged but not rejected
- incremental run uses the existing fact as predecessor
- late-arriving report repairs the following row
- repeated transform is idempotent
- one-time backfill restores legacy rows and writes the marker
- full refresh rebuilds movement metrics
- empty fact table reported as WARN
- inconsistent `is_signal_gap` reported as FAIL
- negative elapsed time reported as FAIL
- schema contains all ten Phase 4 columns
- publish includes the movement columns

Full suite: **50 tests pass** (9 smoke + 8 reference + 8 port + 9 area + 16
movement).

### 8.10 Phase 4 acceptance checklist

- [x] Reports ordered by timestamp per MMSI.
- [x] Previous observation retrieved with `LAG`.
- [x] Elapsed time calculated.
- [x] Haversine distance calculated.
- [x] Derived speed calculated.
- [x] Speed difference calculated.
- [x] Course change calculated as a signed shortest turn.
- [x] Signal gaps detected with a configurable threshold.
- [x] Invalid movement observations flagged without deleting them.
- [x] Original AIS measurements preserved.
- [x] Late-arriving reports repair the following row.
- [x] One-time backfill for legacy rows, tracked by a marker.
- [x] Quality validation reported in the transform.
- [x] Included in the serving artifact (DuckDB + Parquet).
- [x] `--full-refresh` rebuilds the metrics.
- [x] 16 offline tests added; full suite passes.

---

## 9. Phase 5 — Maritime spatial enrichment

Phase 5 adds one nullable column, `maritime_area_key`, to
`fact_position_reports` and fills it with a point-in-polygon match against
`silver_maritime_areas`. It creates no new table and does not change any Silver
table, `dim_vessel`, `dim_port`, `dim_maritime_area`, or `fact_voyage_updates`.

### 9.1 New and changed files

| File | Change |
|---|---|
| `sql/32_position_maritime_area.sql` | **new** — scope-driven point-in-polygon assignment |
| `sql/10_schema.sql` | `maritime_area_key BIGINT` + idempotent `ALTER TABLE` migration |
| `transform.py` | spatial step, backfill/reload markers, `validate_position_maritime_area()` |
| `tests/test_maritime_area_enrichment.py` | **new** — 14 offline tests |
| `docs/STAR_SCHEMA.md`, `README.md`, `docs/IMPLEMENTATION_NOTES.md` | documentation |

No new configuration variables are required: the spatial step uses the
reference data already loaded by Phase 1 and the `spatial` extension already
used by the reference loader.

### 9.2 Schema

`fact_position_reports` gains one nullable `BIGINT` column, appended after the
Phase 4 movement columns. Appending it in both the `CREATE` statement and the
`ALTER` migration keeps a freshly created database and an upgraded one in the
same column order.

`maritime_area_key` is a **logical** reference to
`dim_maritime_area.maritime_area_key`, not a database foreign key. DuckDB does
not support adding a foreign key with `ALTER TABLE`, so a constraint declared
only in the `CREATE` statement would exist on a fresh database but not on the
live upgraded one. Referential integrity is therefore enforced by the Phase 5
quality check instead.

### 9.3 Matching and overlap resolution

- A coordinate is validated first: latitude must be in `[-90, 90]` and
  longitude in `[-180, 180]`, and both must be non-NULL. Invalid or missing
  coordinates never become a point.
- A valid coordinate becomes `ST_Point(longitude, latitude)` and is matched with
  `ST_Covers` against `silver_maritime_areas.geometry`. `ST_Covers` is used
  instead of `ST_Contains` so a point exactly on a polygon boundary still
  matches. The Silver table keeps its RTREE index.
- Marine Regions UNION features can overlap (joint regimes, overlapping claims,
  land + EEZ unions). When a point falls inside several polygons, the match is
  deterministic: **smallest `area_km2` wins**, with `source_area_id` as the
  tie-break. Smaller features are the more specific match, and the tie-break
  keeps results stable across runs.
- A valid point outside every polygon gets `maritime_area_key = NULL`. No value
  is invented.
- The original AIS measurements are never modified; only `maritime_area_key` is
  written.

### 9.4 Incremental behaviour, backfill and reference reloads

`30_gold_load.sql` leaves `_position_candidates` populated with the facts
inserted in this run. A normal incremental run creates `_spatial_scope` from
those facts (joined back on `mmsi`, `timestamp_utc`, `latitude` and `longitude`)
and enriches only them.

Two situations widen the scope to **every** fact:

1. **Legacy backfill.** On the first Phase 5 run against a database that
   already has facts, the `position_maritime_area_v1` marker is absent, so every
   fact is enriched once. The marker is then written.
2. **Reference reload.** The marker stores the Marine Regions load timestamp
   (`reference_dataset_metadata.loaded_at`, falling back to
   `max(dim_maritime_area.source_loaded_at)`) in `transform_state.last_received_at`.
   When the signature changes, every fact is re-enriched. This reassigns keys
   after a new snapshot and clears keys whose area disappeared.

A `--full-refresh` drops `transform_state` and rebuilds the facts, so the new
facts are enriched as part of the normal new-fact scope and the marker is
written again.

### 9.5 Coordinate validation and unmatched observations

Invalid or missing coordinates are counted as `invalid_coordinates`; they are
left `NULL`. Valid points outside every polygon are counted as
`unmatched_rows`; they are also left `NULL`. The transform log therefore tracks
both categories without inventing a fallback area.

### 9.6 Quality checks

`transform.validate_position_maritime_area()` runs after the spatial step and
is returned as `spatial_quality`.

| Check | Severity |
|---|---|
| `maritime_area_key` not present in `dim_maritime_area` | FAIL |
| a key on a fact with invalid/missing coordinates | FAIL |
| empty fact table | WARN |
| empty `dim_maritime_area` (nothing to match against) | WARN |
| valid points outside every polygon | informational count |
| invalid coordinates | informational count |
| matched / unmatched row counts | reported |

Unmatched observations are expected and are **not** a quality failure. The
hard failures are structural: a broken logical reference, or a key that should
have been cleared because the coordinate is invalid.

### 9.7 Validation results (copy)

Run against a copy of the live Phase 4 warehouse before touching production:

```
rows=317; matched_rows=317; unmatched_rows=0
invalid_coordinates=0; invalid_coordinates_with_key=0
orphan_keys=0; reference_rows=328
status=PASS
```

The copy matched every fact to a Marine Regions area:

| Area | `pol_type` | Reports |
|---|---|---|
| Singapore | Union EEZ and country | 295 |
| Indonesia | Union EEZ and country | 22 |

All 317 reports matched because the Marine Regions product is a union of land
and EEZ boundaries and the sample is concentrated in the Singapore Strait.

- A second transform left every key unchanged (idempotent).
- `--full-refresh` rebuilt 317 facts with spatial quality **PASS**.
- Publish wrote `fact_position_reports` to both the serving DuckDB and Parquet;
  both contain `maritime_area_key`, 317 rows, and 317 matched rows. The serving
  database also contains `dim_maritime_area` (328 rows).

### 9.8 Live warehouse load

After the copy tests passed, the transform was run against the live warehouse:

```bat
python transform.py --db data/maritime_prod.duckdb
```

The log reported `Backfilling maritime area keys for 317 existing facts`, then
spatial quality **PASS**:

```
rows=317; matched_rows=317; unmatched_rows=0
invalid_coordinates=0; invalid_coordinates_with_key=0
orphan_keys=0; reference_rows=328
```

Counts after the live run:

| Table | Count |
|---|---|
| `fact_position_reports` | 317 |
| `fact_voyage_updates` | 48 |
| `dim_vessel` | 128 |
| `dim_port` | 14,816 |
| `dim_maritime_area` | 328 |

`transform_state` now contains `silver_gold`, `position_movement_v1` and
`position_maritime_area_v1`.

The live serving artifact was refreshed with:

```bat
python transform.py --db data/maritime_prod.duckdb --publish --serving-mode both
```

Both `data/maritime_serving.duckdb` and
`data/serving/fact_position_reports.parquet` now contain 317 facts with
`maritime_area_key`, 317 matched rows, and no orphan keys.

### 9.9 Tests

14 new tests in `tests/test_maritime_area_enrichment.py`:

- overlapping polygons resolve to the smallest area
- boundary points match with `ST_Covers`
- unmatched points stay NULL and are counted
- incremental runs enrich only new facts
- legacy backfill assigns keys once and writes the marker
- repeated transform is idempotent
- full refresh rebuilds spatial keys
- a reference reload re-enriches every fact
- removed reference areas clear stale keys
- invalid coordinates are left NULL
- quality fails on an orphan key
- quality fails on a key with invalid coordinates
- empty fact table reported as WARN
- schema and publish include `maritime_area_key`

Full suite: **64 tests pass** (9 smoke + 8 reference + 8 port + 9 area + 16
movement + 14 spatial).

### 9.10 Phase 5 acceptance checklist

- [x] AIS coordinates validated before matching.
- [x] Coordinates converted to spatial points (`ST_Point(longitude, latitude)`).
- [x] Point-in-polygon matching performed during enrichment, not dashboard queries.
- [x] `maritime_area_key` assigned to `fact_position_reports`.
- [x] Overlapping polygons resolved deterministically (smallest `area_km2`).
- [x] Boundary points handled with `ST_Covers`.
- [x] Invalid/missing coordinates and unmatched points left `NULL`, never invented.
- [x] Unmatched observations counted and reported.
- [x] Logical referential integrity validated (orphan keys fail).
- [x] Incremental enrichment, one-time backfill and reference-reload handling.
- [x] `--full-refresh` rebuilds the keys.
- [x] Quality validation reported in the transform.
- [x] Included in the serving artifact (DuckDB + Parquet).
- [x] 14 offline tests added; full suite passes.

---

## 10. Phase 6 — Vessel activity segmentation

Phase 6 turns individual position observations into derived activity segments.
It adds one Gold fact table, `fact_vessel_activity`, and does not change any
Silver table, `dim_vessel`, `dim_port`, `dim_maritime_area`,
`fact_position_reports` or `fact_voyage_updates`.

### 10.1 New and changed files

| File | Change |
|---|---|
| `sql/33_vessel_activity.sql` | **new** — scope-driven activity segmentation |
| `sql/10_schema.sql` | `fact_vessel_activity` + `seq_fact_vessel_activity` |
| `sql/00_reset.sql` | drops the new table and sequence on `--full-refresh` |
| `transform.py` | activity step, threshold signature marker, `validate_vessel_activity()` |
| `settings.py` | three configurable activity boundaries |
| `publish.py` | `fact_vessel_activity` added to `SERVING_TABLES` |
| `tests/test_vessel_activity.py` | **new** — 14 offline tests |
| `docs/STAR_SCHEMA.md`, `README.md`, `docs/IMPLEMENTATION_NOTES.md` | documentation |

### 10.2 Schema

`fact_vessel_activity` is a new fact table with one row per derived segment:

```
activity_id              BIGINT
mmsi                     VARCHAR   FK -> dim_vessel.mmsi
activity_start_timestamp TIMESTAMP
activity_end_timestamp   TIMESTAMP
activity_state           VARCHAR
start_latitude           DOUBLE
start_longitude          DOUBLE
end_latitude             DOUBLE
end_longitude            DOUBLE
duration_minutes         DOUBLE
distance_nm              DOUBLE
average_speed_knots      DOUBLE
max_speed_knots          DOUBLE
position_count           BIGINT
signal_gap_count         BIGINT
```

`activity_id` comes from `seq_fact_vessel_activity`. It is a surrogate
assigned on every rebuild, not a stable natural key: rebuilding a vessel
replaces all of its segments, which is the only safe response to a
late-arriving observation.

The table is a child of `dim_vessel` and is included in the serving artifact,
so at the end of Phase 6 the serving layer contained seven Gold tables (four
dimensions and three facts); Phase 7 adds the fourth fact.

### 10.3 Configurable classification

Each observation is classified from its reported `speed_over_ground`:

| Condition | `activity_state` |
|---|---|
| `is_signal_gap` is true | `SIGNAL_GAP` |
| speed is `NULL` | `UNKNOWN` |
| speed ≤ `AIS_ACTIVITY_STATIONARY_MAX_KNOTS` | `STATIONARY` |
| speed ≤ `AIS_ACTIVITY_SLOW_MAX_KNOTS` | `SLOW_MOVEMENT` |
| speed ≤ `AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS` | `MOVING` |
| otherwise | `HIGH_SPEED` |

The thresholds are resolved from arguments, then environment variables, then
`settings.py`. The defaults are:

| Variable | Default | Meaning |
|---|---|---|
| `AIS_ACTIVITY_STATIONARY_MAX_KNOTS` | `0.5` | upper bound of `STATIONARY` |
| `AIS_ACTIVITY_SLOW_MAX_KNOTS` | `3.0` | upper bound of `SLOW_MOVEMENT` |
| `AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS` | `15.0` | upper bound of `MOVING`; above it is `HIGH_SPEED` |

The values must be non-decreasing; equal boundaries are allowed and simply make
a band empty. They are written into the per-run `_run` temp table, so the SQL
never hard-codes them.

### 10.4 Segmentation and signal gaps

Observations are ordered per vessel by `(timestamp_utc, report_id)`. A new
segment starts at the first observation and whenever `activity_state` changes.
Consecutive observations with the same state are grouped.

Because a gap observation is classified `SIGNAL_GAP`, a segment never spans an
unreported period: the gap starts its own segment, and the activity that
follows starts another. Consecutive gap observations group together, so
`signal_gap_count` can be greater than one even though it is usually exactly
one.

Segment metrics:

- `activity_start_timestamp` / `activity_end_timestamp` — first / last
  observation in the segment.
- `duration_minutes` — wall-clock `end - start`.
- `distance_nm` — sum of `distance_from_previous_nm` **between** the first and
  last observation of the segment. The jump into the segment (from the
  previous segment) is excluded, so distance and duration cover the same
  interval and average speed is consistent.
- `average_speed_knots` — `distance_nm / (duration_minutes / 60)`; `NULL` when
  duration is zero (a one-observation segment).
- `max_speed_knots` — highest reported `speed_over_ground` in the segment.
- `position_count` — observations in the segment.
- `signal_gap_count` — observations flagged `is_signal_gap`.

The original AIS measurements are never modified.

### 10.5 Incremental behaviour, backfill and threshold changes

`30_gold_load.sql` leaves `_position_candidates` populated with the facts
inserted in this run. A normal incremental run creates `_activity_scope` from
the distinct MMSIs in that table and rebuilds **all segments of those vessels**.
Rebuilding the whole vessel is necessary because a late-arriving observation can
change the predecessor chain and move any segment boundary after it.

Two situations widen the scope to every vessel:

1. **Legacy backfill.** On the first Phase 6 run against a database that already
   has facts, the `vessel_activity_v1` marker is absent, so every fact is
   segmented once. The marker is then written.
2. **Threshold change.** The marker stores a SHA-256-derived timestamp
   signature of the three boundaries in `transform_state.last_received_at`.
   When the signature changes, every vessel is re-segmented, so old segments
   never keep a stale state.

A `--full-refresh` drops `transform_state` and the activity table, so the next
run segments the rebuilt facts from scratch.

Activity classification depends on Phase 4's `is_signal_gap`. Phase 4 does not
recompute existing movement flags when `AIS_GAP_THRESHOLD_MINUTES` changes, so
change that threshold only with a `--full-refresh` (or after the affected
vessels receive new facts). The Phase 6 marker signature covers the three
activity boundaries; it does not duplicate Phase 4's gap threshold.

### 10.6 Quality checks

`transform.validate_vessel_activity()` runs after segmentation and is returned
as `activity_quality`.

| Check | Severity |
|---|---|
| state not in the six allowed values | FAIL |
| missing start/end timestamp | FAIL |
| end before start / negative duration | FAIL |
| `position_count < 1` or invalid `signal_gap_count` | FAIL |
| negative distance or speed | FAIL |
| one coordinate present and the other missing | FAIL |
| overlapping segments for one vessel | FAIL |
| `SIGNAL_GAP` state without a gap observation, or the reverse | FAIL |
| duration/average inconsistent with the stored metrics | FAIL |
| missing or duplicate `activity_id` | FAIL |
| `mmsi` not in `dim_vessel` | FAIL |
| `SUM(position_count)` ≠ position-fact count | FAIL |
| out-of-range coordinates inherited from a fact | WARN |
| empty activity table | WARN |

The coverage check is what proves every position belongs to exactly one
segment. Out-of-range coordinates are a WARN, not a FAIL: Phase 5 already owns
that upstream data-quality signal, and the segment is still structurally sound.

### 10.7 Validation results (copy)

Run against a copy of the live Phase 5 warehouse before touching production:

```
rows=130; vessels=120; covered_positions=317; source_rows=317
signal_gap_segments=0; unknown_segments=2
invalid_state=0; overlapping_segments=0; inconsistent_start_coordinates=0
inconsistent_end_coordinates=0; out_of_range_start_coordinates=0
out_of_range_end_coordinates=0; duration_inconsistent=0
average_speed_inconsistent=0; missing_ids=0; duplicate_ids=0; orphan_mmsi=0
status=PASS
```

State distribution:

| State | Segments |
|---|---|
| `STATIONARY` | 90 |
| `MOVING` | 28 |
| `SLOW_MOVEMENT` | 10 |
| `UNKNOWN` | 2 |

The 317 facts belong to 120 vessels; the maximum number of segments for one
vessel is three. A second transform left the table at 130 rows (idempotent).

### 10.8 Live warehouse load

After the copy tests passed, the transform was run against the live warehouse
and the serving artifact was refreshed:

```bat
python transform.py --db data/maritime_prod.duckdb --publish
```

The log reported `Backfilling vessel activity segments for 317 existing facts`,
then activity quality **PASS** with the same 130 segments / 120 vessels. Counts
after the run:

| Table | Count |
|---|---|
| `fact_position_reports` | 317 |
| `fact_voyage_updates` | 48 |
| `fact_vessel_activity` | 130 |
| `dim_vessel` | 128 |
| `dim_port` | 14,816 |
| `dim_maritime_area` | 328 |

`transform_state` now contains `silver_gold`, `position_movement_v1`,
`position_maritime_area_v1` and `vessel_activity_v1`.

Both `data/maritime_serving.duckdb` and `data/serving/fact_vessel_activity.parquet`
now contain the 130 segments. At that point the serving database had seven
Gold tables; Phase 7 adds `fact_port_calls`.

### 10.9 Tests

14 new tests in `tests/test_vessel_activity.py`:

- speed bands classify at the exact boundaries
- consecutive same-state observations form one segment
- state changes split segments
- a one-observation segment has a `NULL` average speed
- a signal gap starts a `SIGNAL_GAP` segment and is not attributed across it
- incremental runs rebuild only the affected vessel
- a late-arriving observation reorders the whole vessel
- a rerun without new data is idempotent
- removing the marker restores segments through the backfill path
- a threshold change re-segments every vessel
- an invalid threshold order is rejected
- quality flags overlapping segments
- publish includes the activity table in DuckDB and Parquet
- `--full-refresh` rebuilds the segments

Full suite: **78 tests pass** (9 smoke + 8 reference + 8 port + 9 area + 16
movement + 14 spatial + 14 activity).

### 10.10 Phase 6 acceptance checklist

- [x] Activity thresholds are configuration-driven, not hard-coded.
- [x] Each observation is classified into `STATIONARY`, `SLOW_MOVEMENT`,
      `MOVING`, `HIGH_SPEED`, `SIGNAL_GAP` or `UNKNOWN`.
- [x] State changes split consecutive observations into segments.
- [x] `fact_vessel_activity` has one row per derived segment.
- [x] Duration, distance, average speed, maximum speed and position count are
      calculated.
- [x] Signal gaps start their own segment and are counted.
- [x] Incremental runs rebuild the affected vessels; legacy facts are backfilled
      once.
- [x] A threshold change triggers a full re-segmentation.
- [x] Quality validation covers structure, coverage and metric consistency.
- [x] Included in the serving artifact (DuckDB + Parquet).
- [x] 14 offline tests added; full suite passes.

---

## 11. Phase 7 — Port detection and port calls

Phase 7 turns position observations into inferred vessel visits. It adds one
Gold fact table, `fact_port_calls`, and three derived columns to
`fact_position_reports`. No Silver table, dimension or existing fact is
redefined.

The phase is deliberately **two steps**:

1. `34_position_port.sql` records the lower-level spatial observation on each
   position fact: the nearest port inside the radius, its distance, and a
   boolean flag.
2. `35_port_calls.sql` turns a continuous run of those observations into a
   visit (arrival, presence, dwell, departure).

Keeping the observation separate matters. Being near a port is weak evidence;
a call needs continuous presence and a minimum dwell. The split also lets a
dwell-only change rebuild calls without re-running the spatial match.

### 11.1 New and changed files

| File | Change |
|---|---|
| `sql/34_position_port.sql` | **new** — nearest-port proximity observation |
| `sql/35_port_calls.sql` | **new** — presence runs and port-call inference |
| `sql/10_schema.sql` | `fact_port_calls` + `seq_fact_port_calls`; three columns appended to `fact_position_reports`; idempotent `ALTER TABLE` upgrades |
| `sql/00_reset.sql` | drops the new table and sequence on `--full-refresh` |
| `transform.py` | proximity and call steps, two markers, `validate_position_port()` and `validate_port_calls()` |
| `settings.py` | two configurable port thresholds |
| `publish.py` | `fact_port_calls` added to `SERVING_TABLES` |
| `tests/test_port_calls.py` | **new** — 18 offline tests at Phase 7, 25 after the Phase 2 hardening |
| `docs/STAR_SCHEMA.md`, `README.md`, `docs/IMPLEMENTATION_NOTES.md`, `.env.example` | documentation |

### 11.2 Schema

Three columns are appended to `fact_position_reports`:

```
port_key             BIGINT    -- nearest port inside the radius, NULL outside
distance_to_port_nm  DOUBLE    -- great-circle distance to that port, NULL outside
within_port_radius   BOOLEAN   -- TRUE when a port is inside the radius
```

`port_key` is a **logical** reference to `dim_port.port_key`, following the
Phase 5 `maritime_area_key` pattern: a reference reload can remove a port, and
DuckDB cannot add a foreign key with `ALTER TABLE`. The quality check enforces
referential integrity instead.

`fact_port_calls` is a new derived fact with one row per inferred visit:

```
port_call_key               BIGINT
mmsi                        VARCHAR   FK -> dim_vessel.mmsi
port_key                    BIGINT    logical -> dim_port.port_key
arrival_timestamp           TIMESTAMP
departure_timestamp         TIMESTAMP
duration_minutes            DOUBLE
arrival_latitude            DOUBLE
arrival_longitude           DOUBLE
departure_latitude          DOUBLE
departure_longitude         DOUBLE
minimum_distance_to_port_nm DOUBLE
positions_inside_port       BIGINT
average_speed_knots         DOUBLE
maximum_speed_knots         DOUBLE
detection_method            VARCHAR   always 'RADIUS_DWELL'
confidence_level            VARCHAR   HIGH / MEDIUM / LOW
is_open                     BOOLEAN
destination_match_status    VARCHAR   MATCHED / UNMATCHED / MISSING / INVALID_FORMAT
created_at                  TIMESTAMP
```

`port_call_key` comes from `seq_fact_port_calls` and is reassigned whenever a
vessel is rebuilt; it is not a stable natural key. Consumers that need a stable
identifier should use `(mmsi, arrival_timestamp, port_key)`.

`is_open` and `destination_match_status` are extensions beyond the spec's
suggested schema. `is_open` is necessary to distinguish a completed visit from
one cut off by the end of the data; `destination_match_status` records the
voyage evidence without letting it override the spatial evidence.

Phase 7 leaves the serving layer with **eight** Gold tables (four dimensions and
four facts). Phase 8 raises that to ten.

### 11.3 Configurable thresholds

| Variable | Default | Meaning |
|---|---|---|
| `AIS_PORT_DETECTION_RADIUS_NM` | `3.0` | maximum great-circle distance from a port to count as inside it; must be > 0 |
| `AIS_MIN_PORT_DWELL_MINUTES` | `10.0` | minimum observed presence for a run to become a call; `0` allows single-observation calls |
| `AIS_PORT_AREA_RADIUS_NM` | `5.0` | merge contiguous presence runs when their ports are at most this far apart; must be > 0 |
| `AIS_DESTINATION_MATCH_RADIUS_NM` | `15.0` | same-country destination-distance fallback; `0` disables it, must be >= 0 |

All four are resolved from arguments, then environment variables, then
`settings.py`, and written into the per-run `_run` temp table. The SQL contains
no threshold literals.

The defaults are tuned to the short Singapore snapshot used to validate the
pipeline (about 25 minutes of traffic). Production traffic should use a larger
dwell — a real port stay is hours, not minutes.

### 11.4 Proximity observation

For every scoped position fact:

1. A conservative degree bounding box narrows the 14k-row `dim_port` to the
   ports near the fact.
2. The exact Haversine distance (same formula and Earth radius as Phase 4) is
   computed for those candidates.
3. The **nearest** port wins, with `port_key` as a deterministic tie-break.
4. Ports outside the radius are ignored, so a fact far from every port gets
   `port_key = NULL`, `distance_to_port_nm = NULL` and
   `within_port_radius = FALSE` rather than a misleading "nearest port 300 nm
   away".

Invalid or missing coordinates never become a match. Scoped facts without a
match are explicitly reset, which also clears a stale key when the radius
shrinks or the reference removes a port.

### 11.5 Call detection and metrics

Observations are ordered per vessel by `(timestamp_utc, report_id)`.

1. A **presence run** is a maximal consecutive sequence of observations whose
   nearest port is the same and inside the radius. An observation outside every
   radius, or near a different port, ends the run. Leaving and re-entering
   therefore produces two visits, not one.
2. Two **contiguous** runs (the previous run's next observation is the current
   run's arrival, so no outside observation intervened) merge into one visit
   when their ports are at most `AIS_PORT_AREA_RADIUS_NM` apart. This is the
   dense-terminal fix: berth drift that alternates the nearest terminal stays
   one visit. A run separated by an outside observation is never merged, so a
   real departure is preserved.
3. A merged visit reports the **dominant port**: the port with the most
   in-radius observations, then the longest presence, then the lowest
   `port_key`. Metrics are recomputed from the underlying runs; pre-computed
   call rows are never summed.
4. `arrival_timestamp` is the first observation of the visit;
   `departure_timestamp` is the last. The true crossing lies between the last
   inside observation and the next outside one; using the last inside
   observation is the conservative choice and keeps every metric supported by
   evidence.
5. `is_open = TRUE` when the visit reaches the vessel's last observation, i.e.
   no departure was observed. The departure columns then hold the last known
   position inside the radius, not an observed crossing.
6. A visit becomes a call only when its observed dwell is at least
   `AIS_MIN_PORT_DWELL_MINUTES`. An open visit that has not yet lasted the
   minimum is not a call.

Metrics:

| Column | Definition |
|---|---|
| `duration_minutes` | `departure_timestamp - arrival_timestamp` (includes any merged gap) |
| `positions_inside_port` | observations in the visit |
| `minimum_distance_to_port_nm` | closest approach during the visit |
| `average_speed_knots` | position-weighted mean reported `speed_over_ground` |
| `maximum_speed_knots` | highest reported `speed_over_ground` in the visit |
| `arrival_*` / `departure_*` | first / last position of the visit |

The original AIS measurements are never modified.

### 11.6 Confidence

Rule version `port_calls_v2`:

| Level | Condition |
|---|---|
| `HIGH` | at least 3 observations **and** maximum reported speed ≤ `AIS_ACTIVITY_SLOW_MAX_KNOTS` (Phase 6 slow-movement bound, default `3.0`) |
| `MEDIUM` | at least 2 observations, but not `HIGH` |
| `LOW` | a single observation (possible only when the minimum dwell is `0`) |

Reusing the Phase 6 slow bound keeps "stationary or slow" consistent across the
two derived facts. The thresholds are documented here and versioned by the
`port_calls_v2` marker.

### 11.7 Destination validation

The latest `fact_voyage_updates` row with `reported_at <= arrival_timestamp` is
compared with the detected port. The latest row wins even when its destination
is `NULL` (that is `MISSING`); an older value is never resurrected. The result
is **recorded only**; it never overrides the spatial evidence.

| Status | Meaning |
|---|---|
| `MATCHED` | the destination names or resolves to the detected port, or resolves to a same-country port within `AIS_DESTINATION_MATCH_RADIUS_NM` |
| `UNMATCHED` | a destination is present but names something else |
| `MISSING` | no destination was reported at or before arrival (Silver turns an empty/whitespace destination into `NULL`) |
| `INVALID_FORMAT` | the destination is punctuation only, or longer than 60 characters |

Comparison uppercases, trims and compacts the destination to alphanumerics
before matching. A compact destination of at least four characters may also
match inside the compact port name, so `"TANJONG PAGAR"` and
`"TANJONGPAGARTERMINAL"` both match `Tanjong Pagar`.

The destination is also **resolved** to one reference port, in this order:

1. an exact compact `port_code` (`SGSIN`);
2. an exact compact `port_name` (`SINGAPORE`);
3. a 5-character port code at the start or end of a longer token
   (`SGSIN PEBGB` → `SGSIN`).

The detected port then matches when it is that resolved port, or is in the
**same country** and within `AIS_DESTINATION_MATCH_RADIUS_NM` (default `15.0`
nm). The country guard is deliberate: it lets the broad Singapore code `SGSIN`
match a terminal such as `SGTPG` while preventing a nearby port across a border
(for example Batam, Indonesia) from matching. Set the radius to `0` to disable
the distance fallback and keep only exact matches. The status remains evidence
for analysts, not a correctness gate.

The Upply `zone_code` is deliberately **not** a match criterion. It is a broad
region (for example `AS-SIN` alone spans 13 countries), so matching on it would
link unrelated ports thousands of nautical miles apart.

### 11.8 Incremental behaviour, backfill and configuration changes

`30_gold_load.sql` leaves `_position_candidates` populated with the facts
inserted in this run.

- **Proximity.** A normal run enriches only those facts. The scope widens to
  every fact when the `position_port_v1` marker is absent (legacy backfill) or
  when its signature changes.
- **Calls.** A normal run rebuilds **every call of the affected MMSIs**, not
  just the tail: a new observation can open, extend or close the latest visit,
  and a late report can move a run boundary. The scope widens to every vessel
  when the `port_calls_v2` marker is absent or its signature changes.

The two marker signatures are independent:

| Marker | Signature covers |
|---|---|
| `position_port_v1` | detection radius + content signature of `dim_port` |
| `port_calls_v2` | detection radius + minimum dwell + port-area radius + destination-match radius + content signature of `dim_port` |

Consequences:

- Changing **only the dwell, port-area radius or destination-match radius**
  rebuilds calls without re-running the spatial match.
- Changing the **detection radius** or the **port-reference content**
  re-enriches every observation and then rebuilds every call.
- `--full-refresh` drops the markers and both tables, so the next run rebuilds
  from scratch.

The port-reference content signature is computed from the `dim_port` columns
enrichment reads (code, name, country and coordinates), not from
`max(source_loaded_at)`. A reload that changes ports without advancing the
timestamp therefore still invalidates both markers; a timestamp-only or
zone-only change does not force a rebuild. See §16.

### 11.9 Quality checks

`transform.validate_position_port()` runs after the proximity step and is
returned as `port_proximity_quality`.

| Check | Severity |
|---|---|
| `within_port_radius` is NULL | FAIL |
| matched row without a port or a distance | FAIL |
| unmatched row with a port or a distance | FAIL |
| negative distance, or distance beyond the configured radius | FAIL |
| invalid coordinate that nevertheless received a match | FAIL |
| `port_key` not in `dim_port` | FAIL |
| empty facts, invalid coordinates, or empty port reference | WARN |

`transform.validate_port_calls()` runs after the call step and is returned as
`port_call_quality`.

| Check | Severity |
|---|---|
| missing or duplicate `port_call_key`; missing `mmsi`/`port_key` | FAIL |
| missing arrival/departure; departure before arrival; negative or inconsistent duration | FAIL |
| `positions_inside_port < 1`; invalid minimum distance; minimum distance beyond the radius | FAIL |
| negative speeds, or average above maximum | FAIL |
| invalid confidence, method, `is_open` or destination status | FAIL |
| overlapping calls for one vessel, or an open call followed by a later call | FAIL |
| missing/one-sided/invalid arrival or departure coordinates | FAIL |
| orphan `mmsi` or `port_key`; covered positions exceed in-radius facts | FAIL |
| single-position call; dwell above 180 days | WARN |
| empty call table | WARN |

`SUM(positions_inside_port)` may be **less** than the number of in-radius facts:
a presence run shorter than the minimum dwell is correctly discarded, so its
positions are not covered by any call. It must never be greater.

### 11.10 Validation results (copy)

These are the original Phase 7 (rule version `v1`) results. The Phase 2
hardening changed detection and destination matching; see §11.14 for the v2
behaviour and validation.

Run against a copy of the live Phase 6 warehouse before touching production,
with the default radius `3.0` nm and dwell `10.0` minutes:

```
position port proximity: PASS
rows=317; valid_coordinates=317; invalid_coordinates=0
matched_rows=245; unmatched_rows=72; reference_rows=14816
null_within=0; match_without_port=0; match_without_distance=0
port_without_match=0; distance_without_match=0; negative_distance=0
distance_beyond_radius=0; invalid_coordinates_with_match=0; orphan_port_keys=0

port call: PASS
rows=30; vessels=30; ports=6; open_calls=29; closed_calls=1
high_confidence=19; medium_confidence=11; low_confidence=0
covered_positions=151; inside_fact_count=245
destination_matched=0; destination_unmatched=2
destination_missing=28; destination_invalid=0
all structural, metric, overlap and reference checks = 0
```

Calls per detected port:

| Port | Calls | Open | Dwell range (min) |
|---|---|---|---|
| `SGTPG` Tanjong Pagar | 16 | 16 | 11.5–24.0 |
| `SGSEB` Pulau Sebarok | 5 | 4 | 10.8–19.5 |
| `SGKEP` Keppel | 4 | 4 | 17.9–24.0 |
| `SGBKM` Bukit Merah Estate | 2 | 2 | 15.2–21.2 |
| `SGPUB` Pulau Bukom | 2 | 2 | 14.0–17.5 |
| `SGPAP` Pasir Panjang | 1 | 1 | 14.5–14.5 |

The snapshot is only about 25 minutes long, which explains the 29 open calls:
most vessels were still inside the radius when the data ended. The two
`UNMATCHED` destinations were `SGSIN` and `PEBGA` against the detected terminal
`SGTPG`. Under v2, `SGSIN` matches the terminal through resolution plus the
same-country radius; `PEBGA` remains unmatched because it is a terminal code
that is not in the port reference.

A second transform added **0** calls; the keys stayed `1..30`. A dwell-only
change to `15.0` rebuilt 18 calls and left the `position_port_v1` signature
unchanged, confirming the two-step invalidation. Restoring `10.0` rebuilt the
30 calls again.

### 11.11 Live warehouse load

After the copy tests passed, the transform was run against the live warehouse
and the serving artifact was refreshed:

```bat
python transform.py --db data/maritime_prod.duckdb --publish
```

Counts after the run:

| Table | Count |
|---|---|
| `fact_position_reports` | 317 |
| `fact_port_calls` | 30 |
| `fact_voyage_updates` | 48 |
| `fact_vessel_activity` | 130 |
| `dim_vessel` | 128 |
| `dim_port` | 14,816 |
| `dim_maritime_area` | 328 |

`transform_state` now contains `silver_gold`, `position_movement_v1`,
`position_maritime_area_v1`, `vessel_activity_v1`, `position_port_v1` and
`port_calls_v2` (the `v1` marker is retired; the first v2 run rebuilds all
calls).

Both `data/maritime_serving.duckdb` and `data/serving/fact_port_calls.parquet`
contain the 30 calls, and the three new position columns are present in the
published `fact_position_reports`. At the end of Phase 7 the serving database
has eight Gold tables.

### 11.12 Tests

18 new tests at Phase 7, extended to 25 by the Phase 2 hardening:

- the nearest port wins, with a deterministic `port_key` tie-break
- outside every radius, the fact is explicitly unmatched
- a radius change recomputes observations
- a presence shorter than the minimum dwell is not a call
- an open run shorter than the minimum dwell is not a call
- call metrics, arrival/departure positions and the closed/open flag
- an outside observation splits two visits
- a port change splits two visits
- `HIGH` / `MEDIUM` / `LOW` confidence
- destination `MATCHED` / `UNMATCHED` / `MISSING` / `INVALID_FORMAT`
- incremental runs rebuild only the affected vessel and preserve the others
- a rerun without new data is idempotent
- removing the marker restores calls through the backfill path
- quality flags overlapping calls
- publish includes the call table in DuckDB and Parquet
- `--full-refresh` rebuilds calls
- invalid thresholds are rejected
- a broad destination (`SGSIN`, `SGSIN PEBGB`, `SINGAPORE`) matches a terminal
- a broad destination does not match a port across a border
- a shared zone alone does not match two distant ports
- `AIS_DESTINATION_MATCH_RADIUS_NM=0` disables the distance fallback
- contiguous terminal jitter merges into one call with recomputed metrics
- an outside observation prevents a jitter merge
- a port-area radius change rebuilds and merges calls

Full suite after the Phase 2 hardening: **159 tests pass** (25 in
`tests/test_port_calls.py`). The Phase 7 baseline was 96 tests.

### 11.13 Phase 7 acceptance checklist

- [x] Port radius, minimum dwell, port-area radius, destination radius and
      confidence thresholds are configuration-driven, not hard-coded.
- [x] Distance to the nearest port is recorded on every position fact.
- [x] Entry, continuous presence, arrival, dwell and departure are detected.
- [x] A visit requires continuous presence and a minimum dwell.
- [x] Leaving and re-entering, or changing port area, starts a new call;
      contiguous terminal jitter within one port area stays one call.
- [x] `fact_port_calls` carries arrival/departure, duration, distance, position
      count, speeds, confidence and the open flag.
- [x] The reported destination is validated and recorded without overriding
      the spatial evidence.
- [x] Incremental runs rebuild the affected vessels; legacy facts are backfilled
      once.
- [x] Radius/reference changes re-enrich observations; dwell, area and
      destination-radius changes only rebuild calls.
- [x] Quality validation covers structure, metrics, overlap and references.
- [x] Included in the serving artifact (DuckDB + Parquet).
- [x] 25 offline tests in `tests/test_port_calls.py`; full suite passes.

### 11.14 Phase 2 hardening — port semantics

The review of the completed pipeline raised two port issues:

1. **Dense-terminal jitter.** A stationary vessel in Singapore can alternate
   between terminals (for example `SGTPG` and `SGKEP`) as the nearest port
   changes, fragmenting one stay into several short calls.
2. **Broad destination codes.** A vessel reporting `SGSIN` while berthed at
   `SGTPG` was recorded as `UNMATCHED` even though both describe Singapore.

The fix is deliberately conservative:

- **Contiguous-run merge.** Presence runs are still built per `port_key`. Two
  runs merge only when they are contiguous (no observation outside every radius
  between them) and their ports are at most `AIS_PORT_AREA_RADIUS_NM` apart
  (default `5.0`). A real departure always leaves an outside observation, so it
  can never be hidden by the merge. The merged visit reports the dominant port
  and recomputes every metric from the underlying runs.
- **Destination resolution.** The normalized destination is resolved to one
  reference port by exact code, exact name, or a 5-character code at the start
  or end of a longer token. It is `MATCHED` when the detected port is that
  port, or is in the same country and within `AIS_DESTINATION_MATCH_RADIUS_NM`
  (default `15.0`). The same-country guard prevents a broad Singapore code from
  matching Batam or another cross-border port. `zone_code` is not used because
  Upply zones are broad regions, not local port areas.
- **Marker version.** The call marker is now `port_calls_v2`; its signature
  includes the detection radius, dwell, port-area radius, destination radius and
  the port-reference timestamp. The first v2 run rebuilds every call, which
  reassigns `port_call_key` once. The observation marker remains
  `position_port_v1`.

Validation:

- 7 new offline tests cover broad-code resolution, cross-border rejection,
  rejection of zone-only matching, the zero-radius switch, jitter merging,
  real-departure preservation and an area-radius change.
- Full suite: **159 tests pass**.
- A copy of the live warehouse was rebuilt with `dwell=0` as a diagnostic (the
  current capture is shorter than the default dwell). It produced 147 calls:
  3 `MATCHED`, 6 `UNMATCHED`, 138 `MISSING`. `SG SIN` matched `SGCHG` and
  `SGTPG`, and `SGSIN PEBGA` matched `SGPAP`; no cross-border match appeared.
  Terminal codes absent from the port reference (for example `EAEW`, `AEHB`,
  `SG PEBGA`) remain `UNMATCHED`, which is the correct evidence-only result.

Operational note: the first run after upgrading rebuilds all port calls and
all daily rows because the marker signatures changed. This is a one-time cost,
not a recurring one.

---

## 12. Phase 8 — Daily aggregation and `dim_date`

Phase 8 adds the analytical roll-up: a locally generated calendar dimension
(`dim_date`) and a daily vessel fact (`fact_daily_vessel_activity`) at the grain
**(vessel, UTC date)**. No Silver table, existing dimension or existing fact is
redefined. The daily fact is derived from the Phase 4 movement columns, the
Phase 6 activity segments, the Phase 7 port calls and the original position
facts.

### 12.1 New and changed files

| File | Change |
|---|---|
| `sql/36_date_dimension.sql` | **new** — regenerates `dim_date` from the configured range |
| `sql/37_daily_vessel_activity.sql` | **new** — per-vessel daily aggregation |
| `sql/10_schema.sql` | `dim_date` and `fact_daily_vessel_activity`; CHECK constraints; `mmsi` FK to `dim_vessel` |
| `sql/00_reset.sql` | drops both new tables on `--full-refresh` |
| `transform.py` | date/daily steps, two markers, `validate_dim_date()` and `validate_daily_vessel_activity()`, date-range plumbing |
| `settings.py` | `DEFAULT_DATE_DIM_START` / `DEFAULT_DATE_DIM_END` |
| `publish.py` | both tables added to `SERVING_TABLES` (ten tables total) |
| `tests/test_daily_activity.py` | **new** — 20 offline tests |
| `docs/STAR_SCHEMA.md`, `README.md`, `docs/IMPLEMENTATION_NOTES.md`, `.env.example` | documentation |

### 12.2 Schema

`dim_date` is a deterministic calendar dimension, one row per day:

```
date_key      INTEGER  PRIMARY KEY   -- YYYYMMDD (e.g. 20261016)
date          DATE     UNIQUE
year          INTEGER
quarter       INTEGER                -- 1..4
month         INTEGER                -- 1..12
month_name    VARCHAR                -- English month name
week          INTEGER                -- ISO 8601 week (1..53)
day_of_month  INTEGER                -- 1..31
day_of_week   INTEGER                -- ISO 8601, Monday=1 .. Sunday=7
day_name      VARCHAR                -- English day name
is_weekend    BOOLEAN                -- Saturday or Sunday
```

`date_key` is `YYYYMMDD`, so it is human-readable and stable across rebuilds.
`week` and `day_of_week` are ISO 8601, not the DuckDB/SQL Sunday-first
convention. CHECK constraints bound the key range and every calendar attribute.

`fact_daily_vessel_activity` is one row per vessel-day with at least one
position fact:

```
date_key              INTEGER   -- logical -> dim_date.date_key
mmsi                  VARCHAR   FK -> dim_vessel.mmsi
position_count        BIGINT    -- positions observed on the UTC date
distance_traveled_nm  DOUBLE    -- within-day distance (see 12.4)
moving_minutes        DOUBLE
stationary_minutes    DOUBLE
slow_movement_minutes DOUBLE
high_speed_minutes    DOUBLE
signal_gap_minutes    DOUBLE
port_calls_count      BIGINT
unique_ports_visited  BIGINT
average_speed_knots   DOUBLE
maximum_speed_knots   DOUBLE
created_at            TIMESTAMP
```

The CHECK constraints enforce non-negative metrics,
`unique_ports_visited <= port_calls_count`, and
`average_speed_knots <= maximum_speed_knots`. `mmsi` keeps a real foreign key to
`dim_vessel`; `date_key` is a **logical** reference to `dim_date`, consistent
with the other reference keys, because the dimension can be regenerated and
DuckDB cannot add a FK with `ALTER TABLE`. The quality check enforces both
references. Uniqueness of `(mmsi, date_key)` is enforced by the delete-and-insert
rebuild and checked by the validator rather than by a primary key, so a
`--full-refresh` rebuild remains a simple table replacement.

### 12.3 Date-dimension generation

`36_date_dimension.sql` deletes the table and re-inserts one row per day from
`generate_series(date_start, date_end, INTERVAL 1 DAY)`, using DuckDB's
`year`, `quarter`, `month`, `monthname`, `weekofyear`, `day`, `isodow` and
`dayname` functions. The range is inclusive.

The range is resolved from the `date_dim_start` / `date_dim_end` arguments, then
`AIS_DATE_DIM_START` / `AIS_DATE_DIM_END`, then `settings.py`. The default is
**2000-01-01 .. 2100-12-31** (36,890 rows), which covers every plausible AIS
timestamp while keeping the dimension cheap. An end before the start, or a value
that is not an ISO date, is rejected before any SQL runs.

The dimension is only rebuilt when needed, so a normal incremental run leaves it
untouched:

1. the `dim_date_v1` marker is missing;
2. the marker signature (the date range) changed; or
3. the table is empty, or its row count / minimum / maximum no longer match the
   configured range.

The third condition makes the dimension self-healing: a manually deleted day is
restored on the next run even when the range did not change.

### 12.4 Daily metrics and rules

The daily SQL builds four independent per-vessel-day aggregates and joins them
onto a position base, so a row exists **exactly** when at least one timestamped
position was observed that UTC day.

| Metric | Rule |
|---|---|
| `position_count` | number of position facts on the date |
| `distance_traveled_nm` | sum of `distance_from_previous_nm` within the day; the first observation of each day is excluded, so the cross-midnight leg is not attributed to either day |
| `moving_minutes` / `stationary_minutes` / `slow_movement_minutes` / `high_speed_minutes` | Phase 6 timed segments, split at midnight and prorated by the minutes that actually fall in the day |
| `signal_gap_minutes` | Phase 4 gap intervals `[previous_timestamp_utc, timestamp_utc]`, split at midnight and prorated |
| `port_calls_count` | Phase 7 calls whose **arrival** date is the day |
| `unique_ports_visited` | distinct `port_key` among those calls |
| `average_speed_knots` / `maximum_speed_knots` | mean / maximum reported `speed_over_ground` on the day |

Only the four timed states are counted as activity. `SIGNAL_GAP` segments and
`UNKNOWN` observations are excluded: the gap is measured from the silence
interval instead, so the unreported time is reported once and never double
counted. A multi-day silence is therefore attributed to each day it actually
spans.

The original AIS measurements are never modified. Only derived daily rows are
replaced.

### 12.5 Incremental behaviour, backfill and configuration changes

`30_gold_load.sql` leaves `_position_candidates` populated with the facts
inserted in this run. A normal run rebuilds the daily rows for **every MMSI**
that received new facts, and for that vessel it rebuilds **its whole history**,
not just the new date. This is required for late-arrival safety: a new
observation can change the distance, an activity boundary, a signal gap or a
port call of any day of that vessel.

The scope widens to every vessel in three situations:

- the `daily_activity_v1` marker is missing while facts already exist (legacy
  backfill);
- the marker signature changed; or
- the configured date range changed.

The `daily_activity_v1` signature covers the three Phase 6 activity thresholds,
the Phase 7 radius and minimum dwell, the port-reference load timestamp, and the
`dim_date` range. Changing any of them rebuilds every daily row, because each
feeds a daily metric.

| Marker | Signature covers |
|---|---|
| `dim_date_v1` | date range (`date_start`, `date_end`) |
| `daily_activity_v1` | activity thresholds + port radius + minimum dwell + port reference timestamp + date range |

`--full-refresh` drops both markers and both tables, so the next run rebuilds
them from scratch.

### 12.6 Quality checks

`transform.validate_dim_date()` runs after generation and is returned as
`date_dim_quality`.

| Check | Severity |
|---|---|
| missing or duplicate `date_key`; `date_key` not equal to `YYYYMMDD` | FAIL |
| `date_key` outside `10000101..99991231` | FAIL |
| any NULL calendar field | FAIL |
| any calendar attribute disagreeing with DuckDB's date functions, including ISO week/day | FAIL |
| `quarter`/`month`/`week`/`day_of_month`/`day_of_week` out of range | FAIL |
| row count / minimum / maximum not matching the configured range (missing days) | FAIL |
| empty table | WARN |

`transform.validate_daily_vessel_activity()` runs after the daily step and is
returned as `daily_activity_quality`.

| Check | Severity |
|---|---|
| missing `mmsi`/`date_key`; duplicate `(mmsi, date_key)` | FAIL |
| `position_count < 1`; negative distance or minutes | FAIL |
| negative port metrics; `unique_ports_visited > port_calls_count` | FAIL |
| negative speed; average above maximum | FAIL |
| missing `created_at`; orphan `mmsi` or `date_key` | FAIL |
| timestamped positions not counted exactly once | FAIL |
| daily activity minutes exceeding the Phase 6 timed segments | FAIL |
| daily gap minutes exceeding the Phase 4 gap intervals | FAIL |
| any port call not counted on its arrival date | FAIL |
| empty daily table, or positions without a timestamp | WARN |

The activity and gap comparisons are deliberately **one-sided**. A segment or
gap that spans a day with no position has no daily row (the grain requires at
least one position), so those minutes are legitimately absent. Only an excess
would mean double counting.

`fact_position_reports.timestamp_utc` is nullable in the schema, but Silver
always writes `COALESCE(parsed_ts, received_at)`. The daily SQL excludes NULL
timestamps and the validator reports `positions_without_timestamp` as a WARN, so
a future change that introduces one is visible instead of silently dropped.

### 12.7 Validation results (copy)

Run against a copy of the live Phase 7 warehouse before touching production,
with the default date range and thresholds:

```
dim_date quality: PASS
rows=36890; expected_days=36890; missing_days=0
min_date=2000-01-01; max_date=2100-12-31
missing_keys=0; duplicate_keys=0; key_date_mismatch=0
out_of_range_keys=0; null_calendar_fields=0; calendar_mismatch=0
invalid_calendar_values=0

daily vessel activity quality: PASS
rows=120; vessels=120; dates=1 (20261016)
total_positions=317; positions_unaccounted=0
total_activity_minutes=775.300000; activity_minutes_source=775.300000
total_gap_minutes=0; total_port_calls=30; port_calls_source=30
duplicate_grain=0; orphan_mmsi=0; orphan_date_keys=0
all structural and metric checks = 0
```

A second transform added **0** daily rows and left both marker signatures
unchanged, confirming idempotency. Changing the range to `2026-10-01 .. 2026-10-31`
regenerated 31 days and rebuilt the daily rows (`PASS`). Changing only the
minimum dwell to `15.0` rebuilt 18 port calls and every daily row (`PASS`),
confirming that the daily signature reacts to the Phase 7 configuration.

### 12.8 Live warehouse load

After the copy tests passed, the transform was run against the live warehouse
and the serving artifact was refreshed:

```bat
python transform.py --db data/maritime_prod.duckdb --publish
```

Counts after the run:

| Table | Count |
|---|---|
| `fact_position_reports` | 317 |
| `fact_port_calls` | 30 |
| `fact_voyage_updates` | 48 |
| `fact_vessel_activity` | 130 |
| `fact_daily_vessel_activity` | 120 |
| `dim_vessel` | 128 |
| `dim_port` | 14,816 |
| `dim_maritime_area` | 328 |
| `dim_date` | 36,890 |

`transform_state` now contains the earlier six markers plus `dim_date_v1` and
`daily_activity_v1`. Both `data/maritime_serving.duckdb` and the Parquet folder
contain `dim_date` and `fact_daily_vessel_activity`; the serving database has
**ten** Gold tables (five dimensions and five facts).

### 12.9 Tests

20 new tests in `tests/test_daily_activity.py`:

- date-dimension fields, ISO week/day, weekend flag and the leap day
- a range change regenerates the dimension; a deleted day self-heals
- a narrow range reports orphan daily facts instead of dropping them
- the daily grain and per-vessel-day position counts
- distance excludes the cross-midnight leg
- activity minutes are prorated across midnight
- signal-gap minutes are prorated and not double counted against activity
- port metrics are counted by arrival date
- speed metrics use the reported speed
- an idempotent rerun produces no changes and leaves the markers stable
- a late arrival rebuilds only the affected vessel's history
- a missing marker restores the daily rows through the backfill path
- `--full-refresh` rebuilds both Phase 8 tables
- publish includes both tables in DuckDB and Parquet
- quality detects a corrupt calendar, an invalid daily row, a duplicate grain
  and an orphan `date_key`
- an invalid date range is rejected
- an empty database still builds the date dimension

Full suite: **116 tests pass** (96 prior + 20 Phase 8).

### 12.10 Phase 8 acceptance checklist

- [x] `dim_date` is generated locally for a configurable, inclusive range.
- [x] `date_key` is `YYYYMMDD`; week and day-of-week are ISO 8601.
- [x] The dimension is regenerated only when its range signature changes, it is
      empty, or its content no longer matches the range.
- [x] `fact_daily_vessel_activity` has one row per vessel-day with at least one
      position.
- [x] Daily distance excludes the cross-midnight leg.
- [x] Activity and signal-gap minutes are prorated across midnight without
      double counting.
- [x] Port metrics are counted by arrival date; unique ports are distinct keys.
- [x] Average and maximum speed use the reported speed.
- [x] Incremental runs rebuild the affected vessels' whole history; legacy facts
      are backfilled once.
- [x] Threshold, port-reference and date-range changes rebuild every daily row.
- [x] Quality validation covers structure, metrics, references and cross-source
      totals.
- [x] Included in the serving artifact (DuckDB + Parquet), now ten Gold tables.
- [x] 20 offline tests added; full suite passes.

---

## 13. Phase 9 — Data quality and testing

Phase 9 makes the finished warehouse auditable. The per-phase validators check
each table as it is built; this phase adds a single, read-only audit that runs
the cross-cutting integrity checks from the specification over the whole Gold
star schema. It adds no tables and changes no existing pipeline behaviour.

### 13.1 New and changed files

| File | Change |
|---|---|
| `quality.py` | **new** — read-only warehouse audit + CLI |
| `transform.py` | optional `--quality-report` flag runs the audit after the transform and exits `1` on a FAIL |
| `tests/test_quality.py` | **new** — 19 offline tests |
| `README.md`, `docs/STAR_SCHEMA.md`, `docs/IMPLEMENTATION_NOTES.md`, `docs/ENRICHMENT.md` | documentation |

### 13.2 Audit design

`quality.run_checks(con)` returns a structured report:

```
status          PASS / WARN / FAIL / SKIP
generated_at    UTC timestamp
checks[]        name, category, severity, violations, status, description
categories{}    worst status per category
summary{}       checks, passed, failed, warned, skipped, violations
notes           compact one-line summary
```

Status semantics:

| Status | Meaning |
|---|---|
| `PASS` | no check has violations |
| `WARN` | only WARN-severity checks have violations (the movement anomalies Phase 4 deliberately keeps and flags) |
| `FAIL` | at least one FAIL-severity check has violations |
| `SKIP` | every check was skipped because its tables are absent (a partially initialised database) |

The audit issues only SELECTs. It can therefore run against the live warehouse
when no writer holds it, or against the read-only serving copy. Missing tables
produce `SKIP` checks rather than errors, so it is safe on a database that has
not been transformed yet.

### 13.3 Checks by category

**Referential integrity (9 checks)**

- `fact_port_calls.port_key` exists in `dim_port` (the specification's check).
- `fact_position_reports.maritime_area_key` exists in `dim_maritime_area` when
  non-NULL (the specification's check; NULL means "unmatched").
- `fact_position_reports.port_key` exists in `dim_port` when non-NULL.
- `fact_daily_vessel_activity.date_key` exists in `dim_date`.
- Every fact table's `mmsi` exists in `dim_vessel` (positions, voyage updates,
  activity, port calls, daily activity).

**Uniqueness (6 checks)**

- `dim_port.port_code` and `dim_maritime_area.source_area_id` (the
  specification's business keys).
- `fact_port_calls.port_call_key` is present and unique.
- `dim_vessel.mmsi` and `dim_date.date_key` are present and unique.
- `fact_daily_vessel_activity` has one row per `(mmsi, date_key)`.

**Temporal integrity (4 checks)**

- Every port call has `arrival_timestamp < departure_timestamp`.
- `previous_timestamp_utc <= timestamp_utc`.
- `elapsed_seconds >= 0`.
- Every activity segment has `start_timestamp <= end_timestamp`.

**Geographic integrity (6 checks)**

- Position coordinates, port-call arrival/departure coordinates, activity
  start/end coordinates, `dim_port` coordinates, `dim_maritime_area` centroids
  and `dim_aid_to_navigation` coordinates are within
  `-90..90` latitude and `-180..180` longitude. NULL coordinates are allowed
  (AIS sentinels are nulled); only a present out-of-range value is a violation.

**Movement integrity (5 checks)**

| Check | Severity | Rule |
|---|---|---|
| impossible speed | WARN | reported or calculated speed above `AIS_MAX_PLAUSIBLE_SPEED_KNOTS` (default `60.0`) |
| impossible distance | FAIL | distance negative or above half the Earth's circumference (`10,800` nm) |
| zero-time jump | WARN | `elapsed_seconds = 0` with a non-zero distance |
| flagged anomaly | WARN | rows with `is_invalid_movement = TRUE` (kept and reported, not deleted) |
| flag consistency | FAIL | `is_invalid_movement` disagrees with its elapsed-time / distance / speed rule |

Movement anomalies are WARN rather than FAIL because Phase 4 intentionally
preserves and flags impossible observations instead of deleting them. A
negative distance or an inconsistent flag is a real integrity failure.

The flag-consistency check uses the same `AIS_MAX_PLAUSIBLE_SPEED_KNOTS` as the
transform. Run the audit after a transform, or pass
`--max-plausible-speed-knots` explicitly, so the stored flags and the audit use
the same ceiling.

### 13.4 Running the audit

Standalone (recommended against the serving copy):

```bat
python quality.py --db data\maritime_serving.duckdb
python quality.py --db data\maritime_prod.duckdb --json report.json
```

After a transform:

```bat
python transform.py --db data\maritime_prod.duckdb --quality-report
```

`--quality-report` logs the audit summary and every WARN/FAIL check, and exits
`1` when the overall status is `FAIL`. The standalone CLI exits `1` on `FAIL`
and `0` for `PASS`, `WARN` or `SKIP`.

### 13.5 Validation results

Live warehouse (`data/maritime_prod.duckdb`) and serving copy
(`data/maritime_serving.duckdb`):

```
Data quality audit: PASS | checks=30; passed=30; failed=0; warned=0;
skipped=0; violations=0
  referential_integrity    PASS  (9 checks)
  uniqueness               PASS  (6 checks)
  temporal_integrity       PASS  (4 checks)
  geographic_integrity     PASS  (6 checks)
  movement_integrity       PASS  (5 checks)
```

The same audit run through `transform.py --quality-report` on the Phase 8 test
copy also returned `PASS` with 30/30 checks. The live snapshot has no
`is_invalid_movement` rows, so the movement checks are clean rather than WARN.

### 13.6 Tests

19 new tests in `tests/test_quality.py`:

- a clean warehouse passes every check and every category
- the report is JSON-serialisable
- an orphan port call `port_key` and an orphan `maritime_area_key` fail
- a duplicate `port_call_key` and a duplicate daily grain fail
- duplicate `dim_port.port_code` and `dim_maritime_area.source_area_id` fail
  (using constraint-free scratch tables)
- a port call whose departure is before arrival fails
- `previous_timestamp > timestamp` and a negative `elapsed_seconds` fail
- out-of-range position and port coordinates fail
- an impossible speed and a zero-time jump are WARN, not FAIL
- a negative distance and an inconsistent `is_invalid_movement` flag fail
- an empty database skips every check
- the CLI writes JSON and returns zero for `SKIP`

Full suite: **135 tests pass** (116 prior + 19 Phase 9).

### 13.7 Phase 9 acceptance checklist

- [x] `fact_port_calls.port_key -> dim_port.port_key` is verified.
- [x] `fact_position_reports.maritime_area_key -> dim_maritime_area` is
      verified.
- [x] `dim_port.port_code`, `dim_maritime_area.source_area_id` and
      `fact_port_calls.port_call_key` uniqueness is verified.
- [x] `arrival < departure`, `previous_timestamp <= timestamp` and
      `elapsed_seconds >= 0` are verified.
- [x] Latitude and longitude ranges are verified across every coordinate
      column.
- [x] Impossible speeds, distances, negative durations and extreme jumps are
      detected; intentionally retained anomalies are WARN, not FAIL.
- [x] The audit is read-only and can run against the serving copy.
- [x] A missing table skips its checks instead of crashing.
- [x] The transform can run the audit with `--quality-report`.
- [x] Live warehouse and serving copy both pass all 30 checks.
- [x] 19 offline tests added; full suite passes.

---

## 14. Phase 10 — Analytical validation

Phase 10 closes the enrichment by proving the finished star schema answers the
questions the specification asks. It adds no tables and changes no pipeline
behaviour: `analytics.py` runs one named, read-only query per question and
prints a compact report.

### 14.1 New and changed files

| File | Change |
|---|---|
| `analytics.py` | **new** — read-only analytical validation report + CLI |
| `tests/test_analytics.py` | **new** — 17 offline tests |
| `README.md`, `docs/STAR_SCHEMA.md`, `docs/IMPLEMENTATION_NOTES.md`, `docs/ENRICHMENT.md` | documentation |

### 14.2 Design

`analytics.run_analytics(con, limit=10, speed_difference_knots=5.0,
sections=None)` returns a structured report:

```
status          PASS / PARTIAL / SKIP
generated_at    UTC timestamp
sections{}      results grouped by analytical section; each result has
                name, section, title, status, columns, rows, row_count
summary{}       sections, queries, ran, empty, skipped, rows
notes           compact one-line summary
```

Status semantics:

| Status | Meaning |
|---|---|
| `PASS` | every query ran (an empty result is still a successful run) |
| `PARTIAL` | some queries ran and some were skipped because their tables are absent |
| `SKIP` | no query could run because the database is empty |

Per-query status is `OK`, `EMPTY` or `SKIP`. `EMPTY` is a valid analytical
answer — for example, the short Singapore snapshot has no vessel with two port
calls yet — so it does not lower the overall status.

Every query is a `SELECT`. The report can therefore run against the warehouse
when no writer holds it, or against the read-only serving copy. `--limit`
controls how many rows are printed; each query is still fully evaluated so the
report can state the true row count.

### 14.3 Questions answered

**Vessel movement**

- total distance per vessel, from the Phase 4 `distance_from_previous_nm`
  (includes the cross-midnight leg the daily fact deliberately excludes)
- most active vessels, by moving + slow + high-speed minutes from the daily fact
- longest stationary time, from `stationary_minutes`
- most AIS gaps, from `SIGNAL_GAP` segments in `fact_vessel_activity`

**Maritime traffic**

- observations and unique vessels per maritime area
- daily traffic, observations, unique vessels and average speed joined to
  `dim_date`

**Ports**

- visits and unique vessels per port, with average dwell
- the vessels behind each call, newest first
- average, minimum and maximum dwell per port
- repeated visits by the same vessel to the same port

**Voyages**

- the latest reported destination per vessel
- whether a vessel with a reported destination actually had a port call whose
  `destination_match_status` is `MATCHED`
- hours between consecutive inferred port calls for the same vessel

**Data quality**

- calls by `destination_match_status` (`MATCHED` / `UNMATCHED` / `MISSING` /
  `INVALID_FORMAT`)
- the percentage of positions mapped to a maritime area
- the percentage of comparable positions whose reported and calculated speeds
  differ by more than a threshold (default `5.0` knots)

### 14.4 Running the report

Standalone:

```bat
python analytics.py --db data\maritime_serving.duckdb
python analytics.py --db data\maritime_prod.duckdb --json report.json
python analytics.py --section ports --section voyages --limit 20
```

`--section` is repeatable and accepts `vessel_movement`, `maritime_traffic`,
`ports`, `voyages` and `data_quality`. `--speed-difference-knots` overrides the
speed-difference threshold. The CLI returns `0` for `PASS`, `PARTIAL` and
`SKIP`.

### 14.5 Validation results

Live warehouse (`data/maritime_prod.duckdb`) and serving copy
(`data/maritime_serving.duckdb`):

```
Analytical validation: PASS | sections=5; queries=17; ran=17; empty=3;
skipped=0; rows=507
```

The snapshot is a ~25-minute Singapore Strait capture, so the results are small
but coherent:

| Question | Live result |
|---|---|
| most observations by area | Singapore 295 observations, 114 vessels |
| most visits by port | Tanjong Pagar 16 visits, average dwell 16.6 min |
| area coverage | 317 / 317 positions mapped (100.0%) |
| significant speed differences | 0 of 189 comparable positions (max 2.59 kn) |
| destinations matched | 0 `MATCHED`, 2 `UNMATCHED`, 28 `MISSING` |
| empty results | AIS gaps, repeat visits, between-call intervals |

The three empty results are expected: the capture has no signal gaps, every
vessel has at most one call, and no reported destination named a detected port.
The queries are correct; the snapshot simply does not contain those events.

### 14.6 Tests

17 new tests in `tests/test_analytics.py`:

- the catalogue has 17 unique queries covering all five sections
- a clean warehouse passes with no skipped queries
- the report is JSON-serialisable
- distance covers every observed vessel, including a stationary one
- activity and stationary minutes split correctly between two vessels
- AIS-gap segments are counted
- area observations, unique vessels and daily traffic are correct
- port visits, dwell statistics, repeat visits and between-call intervals are
  correct
- reported destinations and destination-presence matching are correct
- destination-match counts, area coverage and speed differences are correct
- an empty database skips every query; a partial database reports `PARTIAL`
- the CLI writes JSON and returns zero

Full suite: **152 tests pass** (135 prior + 17 Phase 10).

### 14.7 Phase 10 acceptance checklist

- [x] Vessel distance, activity, stationary time and AIS gaps are answerable.
- [x] Maritime-area observations, unique vessels and daily traffic are
      answerable.
- [x] Port visits, visitors, dwell time and repeat visits are answerable.
- [x] Reported destinations, destination presence and between-call intervals
      are answerable.
- [x] Destination-match counts, area coverage and speed differences are
      answerable.
- [x] The report is read-only and can run against the serving copy.
- [x] Missing tables produce `SKIP` / `PARTIAL`, not a crash.
- [x] Live warehouse and serving copy both return `PASS` with 17/17 queries.
- [x] 17 offline tests added; full suite passes.

---

## 15. Hardening Phase 3 — daemon robustness

The Phase 10 review raised two daemon risks:

8. **Abrupt stop can skip the final publish.** The daemon already drains and
   republishes on a graceful stop, but a force kill or a silently dead task
   leaves recent data unpublished.
9. **Transform cycles can overrun the refresh interval.** A slow cycle shares
   the process and database with ingestion, and a cycle that approaches or
   exceeds `AIS_TRANSFORM_INTERVAL_SECONDS` can fall behind.

### 15.1 Startup catch-up

`GoldPublisher.run()` now performs one refresh + publish **immediately** on
start, before the first interval wait. If the previous process wrote Bronze
rows but was killed before its final refresh, the serving artifact is repaired
on restart instead of staying stale for up to a full interval. The existing
no-change skip still applies: when nothing changed and every configured
artifact exists, the cycle does not rewrite files.

### 15.2 Task watchdog

`amain()` now starts a `watchdog` task alongside the batch writer, stream
client and Gold publisher. If one of those critical tasks ends unexpectedly
(exception, clean early exit or cancellation), the watchdog:

1. logs the task name and the reason;
2. sets the same stop event as SIGINT/SIGTERM;
3. lets the existing shutdown path cancel the stream, drain the writer and run
   the final refresh/publish.

The stats reporter is observability only and is not watched, so a logging
problem cannot stop ingestion. A service supervisor (NSSM, systemd) can restart
the process after the graceful exit.

### 15.3 Cycle timing and serialisation

`GoldPublisher` records `last_cycle_seconds`, `max_cycle_seconds` and
`cycle_overruns`. Each cycle logs its duration at `INFO`; a cycle longer than
`AIS_TRANSFORM_INTERVAL_SECONDS` logs a `WARNING` that suggests raising the
interval. Cycles never overlap: they run sequentially on the publisher task,
and a `_cycle_lock` also serialises the shutdown `refresh_once()` against an
in-flight cycle. The stats line includes the timing fields.

### 15.4 Validation

- 11 new offline tests in `tests/test_ingest.py` cover: a failing, cleanly
  exiting and cancelled critical task; normal stop; an empty task map; startup
  catch-up before the first interval; overrun warning and counter; fast-cycle
  `INFO` logging; a failed cycle being recorded, not raised; concurrent cycles
  being serialised; and a full `amain()` run whose stream task crashes and
  still drains, stops and closes cleanly.
- Full suite: **170 tests pass**.
- The tests never open a socket and never touch `data/`. The daemon itself was
  not started; the wiring is exercised at the task level, which is where the
  new logic lives.

### 15.5 Acceptance checklist

- [x] A restart publishes data left behind by an abrupt stop.
- [x] A dead critical task triggers the graceful shutdown path instead of a
      silent stall.
- [x] Shutdown still drains the writer and closes the database when a task has
      already failed.
- [x] A slow cycle is timed, logged and warned about.
- [x] Refresh cycles never overlap.
- [x] No new configuration is required; existing deployments inherit the
      behaviour.
- [x] 11 offline tests added; full suite passes.

---

## 16. Hardening Phase 4 — reference freshness

The Phase 10 review raised two reference-data risks:

5. **A port-reference reload can be missed.** The Phase 7/8 markers used
   `max(dim_port.source_loaded_at)`. A reload that changed ports without
   advancing that timestamp left proximity, port calls and daily activity stale
   until `--full-refresh`.
11. **The maritime-area RTREE can degrade after a bulk reload.** The area
    loader uses DELETE + INSERT, and a large delete/insert cycle can leave the
    index bloated even though DuckDB keeps it correct.

### 16.1 Content signature for the port reference

`transform._port_reference_signature()` now returns a content fingerprint of
`dim_port` instead of its newest `source_loaded_at`. It hashes the columns
enrichment actually reads — `port_code`, `port_name`, `country_code`,
`latitude` and `longitude` — with an order-independent
`bit_xor(hash(...))` aggregate. `dim_port.port_code` is unique, so no row can
cancel another. `zone_code` is excluded because Phase 2 stopped using the broad
Upply zone as a match criterion.

Consequences:

- A reload that adds, removes, renames, re-countries or moves a port changes
  the signature and re-enriches all position facts, port calls and daily
  activity, even when `source_loaded_at` is unchanged.
- A reload that only refreshes the timestamp (or changes a column enrichment
  does not read, such as the broad Upply zone) does not change the signature, so
  it does not force a rebuild.
- The Phase 7 observation marker, the port-call marker and the Phase 8 daily
  marker all consume the same fingerprint, so they stay consistent.
- The first run after upgrading rebuilds all port calls and daily rows once,
  because the signature input changed from a timestamp to a string. This is a
  one-time cost; later runs are incremental again.

### 16.2 RTREE rebuild after a bulk area reload

`reference.load_all()` now calls `reference.rebuild_area_spatial_index()` after
`load_maritime_areas()` returns `status == "loaded"`. The helper drops and
recreates `idx_silver_maritime_areas_geom` inside the same transaction, so a
failed reload or rebuild rolls back together. A skipped reload leaves the
existing index untouched; the schema script still creates it when missing.

This keeps Phase 5 point-in-polygon lookups fast and guarantees the index
matches the new rows after a full replacement.

### 16.3 What was not changed

- **CRS validation.** `reference.validate_areas()` and `_source_crs()` already
  validate EPSG:4326 and fall back to the source shapefile's CRS when the stored
  geometry column has no annotation. No change was needed; the behaviour is
  documented here so the review item is closed.
- **Write-lock guidance.** Reference loading still needs the warehouse write
  lock, so the daemon must be stopped first. `reference.main()` already gives
  the `duckdb.IOException` guidance and the `--check` read-only path. The
  guidance is unchanged.

### 16.4 Validation

- 4 new tests in `tests/test_reference.py` cover: the RTREE being rebuilt after
  a `load_all()` reload, not rebuilt when areas are skipped, restored after a
  manual drop, and the no-table guard.
- 3 new tests in `tests/test_port_calls.py` cover: the signature tracking
  content but not a timestamp-only change, returning `None` without `dim_port`,
  and an end-to-end port move with an unchanged `source_loaded_at` that
  re-enriches proximity and removes the stale call.
- Full suite: **177 tests pass**.
- The live warehouse and `data/` were not touched; all tests use temporary
  databases. The reference loader and daemon were not run.

### 16.5 Acceptance checklist

- [x] A port-reference content change invalidates the Phase 7/8 markers even
      when `source_loaded_at` does not advance.
- [x] A timestamp-only change does not force a rebuild.
- [x] The RTREE is rebuilt after a bulk area reload and survives a skipped load.
- [x] CRS validation and write-lock guidance are documented as unchanged.
- [x] 7 offline tests added; full suite passes.

---

## 17. Hardening Phase 5 — retention and maintenance

The Phase 10 review raised two storage risks:

4. **Bronze grows without bound.** `raw_ais_stream` appends indefinitely, so
   over a long 24/7 run the raw JSON table dominates the database file and its
   backups.
10. **DELETE + INSERT rebuilds and file/WAL growth.** Repeated whole-table
    replacements and deletes grow the write-ahead log and leave free blocks
    behind; nothing reported or reclaimed them.

### 17.1 Opt-in, report-only by default

`maintenance.py` is a standalone CLI. With no action flag it only reports:

- database file and write-ahead-log size;
- block accounting from `PRAGMA database_size` — total, used and free blocks,
  with the reusable bytes;
- `raw_ais_stream` and `dead_letter_queue` row counts and `received_at` range;
- the `silver_gold` transform watermark;
- the ten largest non-internal `main` tables by `estimated_size`.

Actions are explicit:

| Flag | Effect |
|---|---|
| `--prune-bronze` | delete `raw_ais_stream` rows older than `--days` (asks first) |
| `--days N` | retention window in days, default 30; requires `--prune-bronze` |
| `--checkpoint` | flush the write-ahead log into the database file |
| `--dry-run` | print the plan, change nothing |
| `--yes` / `-y` | skip the prune confirmation prompt |

The report opens the warehouse read-only; mutating actions need the exclusive
write lock, so the ingestion daemon must be stopped first. Exit codes are `0`
success, `1` failed/refused, `2` usage or database-not-found, and `3` the
warehouse is still open.

### 17.2 Watermark safety

`received_at` is naive UTC. The requested cutoff is `now - days`. The plan is
computed in four steps:

1. If `raw_ais_stream` does not exist, report `no_table`.
2. If it is empty, the plan is ready with zero rows and no watermark is needed.
3. If it has rows but `transform_state.last_received_at` is missing or NULL,
   **refuse** — nothing has been transformed, so every row is still
   unprocessed.
4. Otherwise the effective cutoff is the requested cutoff, clamped to the
   watermark when the watermark is older. Rows are deleted with
   `received_at < effective_cutoff`.

The transform window is inclusive (`received_at BETWEEN from_ts AND to_ts`) and
the watermark is its `to_ts`, so every row strictly older than the watermark
has been processed. Keeping the row exactly at the watermark is deliberately
conservative. If Bronze were ever rewound behind the watermark,
`transform._compute_window()` already clamps and warns instead of moving the
watermark backwards.

A prune is followed automatically by `CHECKPOINT`, so the delete does not sit
in the write-ahead log.

### 17.3 Checkpoint, not VACUUM

DuckDB 1.5.6 marks deleted blocks free for reuse but does not shrink the
database file. `CHECKPOINT` flushes the WAL; `VACUUM` executes but does not
reclaim file size. The CLI therefore offers `CHECKPOINT` and reports reusable
blocks, rather than advertising a compaction that does not happen. Reclaiming
disk space requires an export/rebuild, which is out of scope.

### 17.4 What is not done

- `dead_letter_queue` is reported but not pruned. It is normally small; adding
  it to the same retention window is a possible follow-up.
- There is no background job or scheduler. Pruning is manual, or driven by an
  external scheduler with `--yes`.
- Pruning is irreversible. `transform.py --full-refresh` can only rebuild from
  the Bronze rows that still exist, so a full refresh after pruning reproduces
  only the retained history.

### 17.5 Validation

- 29 new tests in `tests/test_maintenance.py` cover: the report contents and
  rendering, the byte formatter, cutoff selection with a newer and an older
  watermark, the at-watermark boundary, no-watermark refusal (including a NULL
  watermark), an empty Bronze table, a missing table, an aware `now`, direct
  apply and no-op plans, report-only opening read-only, dry-run, `--yes`, the
  yes/no prompt, prune auto-checkpoint, checkpoint-only, dry-run checkpoint,
  missing Bronze, missing database, lock and generic open failures, `--days`
  validation, and the `AIS_DB_PATH` fallback.
- Full suite: **206 tests pass**.
- The live warehouse and `data/` were not touched; all tests use temporary
  databases. The CLI was also smoke-tested against a temporary database, which
  confirmed that a delete frees blocks but does not shrink the file.

### 17.6 Acceptance checklist

- [x] The default keeps every Bronze row; nothing is pruned without an explicit
      flag.
- [x] A prune never deletes a row at or after the transform watermark, and it
      refuses when Bronze has rows but no watermark exists.
- [x] A prune is followed by `CHECKPOINT`.
- [x] The report shows file, WAL, block, Bronze/DLQ and largest-table sizes.
- [x] `VACUUM` is not offered because it does not shrink DuckDB files.
- [x] Pruning is documented as irreversible; `--full-refresh` cannot restore
      pruned history.
- [x] 29 offline tests added; full suite passes.

---

## 18. Hardening Phase 6 — long-run validation

The Phase 10 review's remaining validation gap (issue 7 in
[`IMPLEMENTATION_NOTES.md`](IMPLEMENTATION_NOTES.md#24-known-limitations-and-production-hardening))
was that the only live evidence was a ~25-minute single-region snapshot. Phase 6
adds two things:

1. `soak.py`, a deterministic offline harness that runs a multi-day,
   multi-region fixture through the real transform and audits the result.
2. [`SOAK_RUNBOOK.md`](SOAK_RUNBOOK.md), the operational procedure for a real
   multi-day/multi-region live soak.

The harness is the repeatable gate. The runbook is an operational exercise and
is not executed by the test suite. Neither track starts the daemon or exposes
the API key.

### 18.1 Why an offline harness

The daemon cannot be started in development and the real API key must not be
used, so a live multi-day soak cannot be the only validation. The offline
harness has the properties the review asked for:

- **Deterministic:** a fixed seed and generated timestamps produce identical
  Bronze payloads on every run.
- **Multi-region:** Singapore, Rotterdam, Houston and Shanghai, with real port
  coordinates and one synthetic maritime area per region.
- **Multi-day:** one port call and one fast transit per vessel per day, across
  several days.
- **Both transponder classes:** Class A positions/static and Class B
  positions/static.
- **Outage and catch-up:** one cycle inserts nothing; the next inserts the
  delayed batches plus its own.
- **Retention:** a genuinely unprocessed batch is inserted, then a prune is
  attempted before it is transformed.
- **Convergence:** the same fixture is rebuilt with one full refresh and the
  two Gold layers are compared table by table.
- **Safety:** a temporary database by default; the live warehouse and serving
  paths are refused before any file is created.

### 18.2 Fixture

`REGIONS` holds the four ports:

| Region | Port | Coordinates | Area |
|---|---|---|---|
| Singapore | `SGSIN` | 1.264, 103.840 | `SOAK-SG` |
| Rotterdam | `NLRTM` | 51.955, 4.140 | `SOAK-NL` |
| Houston | `USHOU` | 29.727, -95.017 | `SOAK-US` |
| Shanghai | `CNSHA` | 31.230, 121.474 | `SOAK-CN` |

Each region gets `--vessels-per-region` vessels. Even-indexed vessels are
Class A; odd-indexed vessels are Class B. Every vessel performs:

- four port observations 20 minutes apart (a 60-minute dwell, inside the
  default 3 nm radius), then
- four one-hour transit observations at 18 knots, reaching 72 nm from port.

Class A vessels also broadcast `ShipStaticData` once per day. Their destination
alternates between the home port and another region's port, so the port-call
audit exercises `MATCHED`, `UNMATCHED` and `MISSING`. Class B vessels broadcast
a type-24 `StaticDataReport`. The daily cycle therefore exercises all four
activity bands, signal gaps, movement metrics, port proximity, port calls,
destination validation, voyage updates and daily activity.

### 18.3 Cycle, outage and prune sequence

`build_batches()` produces one batch per timestamp, each containing the rows
for every region and vessel. `_group_batches()` distributes those batches over
`days * cycles_per_day` transform cycles, preserving order.

One cycle (the middle third by default) is the **outage**: it inserts nothing
and runs the transform against the unchanged watermark. The next cycle inserts
the delayed batches plus its own, so the watermark never advances past
unprocessed Bronze. If the outage is the last cycle, a final catch-up cycle is
appended.

After the cycles, one **catch-up batch** is inserted but deliberately not
transformed. `maintenance.plan_prune()` is then called with a cutoff that is
newer than the watermark, so the plan must clamp. The soak verifies:

- the plan is `ready` and `clamped`;
- the deleted row count matches the change in Bronze;
- every catch-up row is still present;
- the watermark did not move.

The catch-up batch is then transformed normally, and the watermark advances to
its timestamp.

### 18.4 Incremental vs full refresh

A second temporary database receives the same reference tables and every
Bronze row (regular batches plus the catch-up batch) in one insert, followed by
`transform.run_transform(full_refresh=True)`.

`compare_databases()` compares the business content of the ten Gold tables.
Surrogate keys (`report_id`, `voyage_id`, `activity_id`, `port_call_key`,
`port_key`, `maritime_area_key`) and wall-clock `created_at` columns are
excluded. `fact_position_reports` and `fact_port_calls` rejoin their reference
keys to the natural `port_code`/`source_area_id`, so the comparison tests the
enrichment result rather than insertion order. Each table is reduced to a row
count and an order-independent MD5 multiset fingerprint.

The comparison ignores keys but not values: a difference in port assignment,
maritime area, movement metrics, activity segmentation, port calls or daily
aggregation fails the criterion.

### 18.5 CLI and report

```bat
python soak.py
python soak.py --days 7 --vessels-per-region 3
python soak.py --db soak.duckdb --keep --report soak_report.json
```

The full flag list is in [`SOAK_RUNBOOK.md`](SOAK_RUNBOOK.md#13-cli-reference).
The JSON report contains the configuration, per-cycle timings and statuses, the
prune plan and outcome, quality and analytics summaries, port-call coverage,
maritime-area coverage, publish verification, the table-by-table comparison,
final counts and a `criteria` array. The overall status is `PASS` only when
every criterion is true and no exception was recorded.

### 18.6 Validation

- 18 new tests in `tests/test_soak.py` cover: live-path refusal for the
  warehouse and serving artifacts, safe temporary paths, protected-path
  construction, the run-level and CLI guards, deterministic fixtures, both
  transponder classes, region/vessel coverage, catch-up ordering, cycle
  grouping, unknown regions, order-independent fingerprints, difference and
  match detection, a small end-to-end soak with publish and full-refresh
  comparison, existing-database refusal, invalid `--prune-days`, unknown
  publish modes, and the CLI JSON report plus temporary-database cleanup.
- Full suite: **224 tests pass**.
- Reference offline run (3 days, 4 regions, 2 vessels/region, 3 cycles/day):
  216 Bronze rows, 9 cycles, 200 position facts, 24 port calls, 32 vessel-days,
  quality `PASS`, analytics `PASS`, prune clamped with 8 unprocessed rows kept,
  serving DuckDB verified, full-refresh comparison `match`, ~10.5 s.
- The live warehouse and `data/` were not touched; all runs used temporary
  databases. The spatial extension was loaded from the existing installation;
  the harness never installs it.

### 18.7 Live runbook

[`SOAK_RUNBOOK.md`](SOAK_RUNBOOK.md) documents the live track: pre-flight
checks, four-region bounding boxes, first-hour checks, the monitoring cadence,
acceptance criteria (72+ hours, two or more regions, no unhandled task death,
no quality `FAIL`, monotonic watermark, verified publish, safe retention,
bounded resources, graceful restart and reconnect), a failure-handling matrix,
shutdown, post-run analysis and key-handling rules.

### 18.8 Acceptance checklist

- [x] A deterministic offline multi-day/multi-region soak exists.
- [x] It drives the real transform, not a mock.
- [x] It covers Class A and Class B positions/static data.
- [x] It simulates an outage and catch-up without losing or double-processing
      rows.
- [x] It inserts genuinely unprocessed Bronze and proves the prune preserves it.
- [x] It publishes and verifies the serving artifact.
- [x] It compares incremental processing with a single full refresh.
- [x] It refuses the live warehouse and serving paths.
- [x] It never starts the daemon or reads the API key.
- [x] The live multi-day/multi-region runbook records acceptance criteria,
      monitoring, failure handling and security.
- [x] 18 offline tests added; full suite passes.
