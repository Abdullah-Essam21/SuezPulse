# AIS Maritime Pipeline

A local, end-to-end pipeline that turns the live [aisstream.io](https://aisstream.io)
WebSocket feed into a queryable maritime Star Schema.

```
aisstream.io ──► ingest.py ──► Bronze (raw JSON)
                                   │
                                   ▼
                             transform.py ──► Silver ──► Gold (star schema)
                                                          │
                                                          ▼
                                                    publish.py ──► serving copy
                                                                   (read-only)
```

Everything runs inside **one** process (`ingest.py`). DuckDB allows a single
read-write process per database file, so the daemon also runs the transform and
publishes a separate serving artifact that dashboards can open safely. See
[`docs/IMPLEMENTATION_NOTES.md`](docs/IMPLEMENTATION_NOTES.md) for the full design
record and [`docs/STAR_SCHEMA.md`](docs/STAR_SCHEMA.md) for the Gold tables.

## Project layout

```
ingest.py        # Bronze ingestion daemon + orchestration
transform.py     # Bronze -> Silver -> Gold runner (CLI + importable API)
publish.py       # Publishes Gold to a reader-safe serving artifact
reference.py     # External reference loader/validator (enrichment Phase 1)
quality.py       # Read-only warehouse data-quality audit (enrichment Phase 9)
analytics.py     # Read-only analytical validation report (enrichment Phase 10)
maintenance.py   # Opt-in Bronze retention + checkpoint/size report
soak.py          # Offline multi-day/multi-region soak + full-refresh comparison
reset_data.py    # Lock-aware wipe for a clean restart
settings.py      # Shared path defaults + logging
requirements.txt
.env.example     # Documented configuration template
sql/             # Schema + load SQL (10_schema, 15-17_reference, 20/25/26/30/31/32 loads)
datasets/        # Raw external reference files (Upply, UN/LOCODE, Marine Regions)
docs/            # Spec, design notes, star-schema and enrichment records
tests/           # Offline test suite
data/            # Runtime output: warehouse, serving copies, logs (git-ignored)
```

## Quickstart

```bat
:: 1. dependencies
python -m pip install -r requirements.txt

:: 2. configuration
copy .env.example .env
::    then edit .env and set AISSTREAM_API_KEY

:: 3. create the Bronze schema (no API key required)
python ingest.py --init-db

:: 4. load the external reference data (enrichment Phase 1; optional for the
::    core pipeline, but required before Phase 2+)
python reference.py --load

:: 5. run the pipeline (ingest + Gold refresh + serving publish)
python ingest.py
```

Runtime files are created automatically under `data/`:

| Path | What it is |
|---|---|
| `data/maritime_prod.duckdb` | the warehouse (Bronze + Silver + Gold) |
| `data/maritime_serving.duckdb` | dashboard-facing serving copy |
| `data/serving/*.parquet` | per-table Parquet serving copy |
| `data/logs/ingest.log` | rotating daemon log |

## Serving modes

Set `AIS_SERVING_MODE` in `.env`:

| Mode | Output |
|---|---|
| `duckdb` | `data/maritime_serving.duckdb` (atomic swap) |
| `parquet` | `data/serving/<table>.parquet` |
| `both` | both artifacts from one refresh (shipped default) |
| `none` | publishing disabled |

Dashboards must read the **serving copy**, never the warehouse while the daemon
runs:

```python
import duckdb

con = duckdb.connect("data/maritime_serving.duckdb", read_only=True)
print(con.execute("SELECT count(*) FROM fact_position_reports").fetchone())
```

## Daemon robustness (hardening Phase 3)

The daemon is built to survive an abrupt stop:

- **Startup catch-up.** On start it runs one refresh + publish immediately, so
  Bronze rows written by a previous process but never published are repaired
  without waiting a full interval.
- **Task watchdog.** If a critical background task (batch writer, stream client
  or Gold publisher) dies unexpectedly, the daemon logs the failure and shuts
  down gracefully, running the normal drain and final publish. A service
  supervisor (NSSM, systemd) can then restart it. The stats reporter is
  observability only and is not watched.
- **Cycle timing.** Every Gold refresh is timed. A cycle longer than
  `AIS_TRANSFORM_INTERVAL_SECONDS` logs a warning; cycles never overlap because
  they run sequentially on one task and a lock also serialises the shutdown
  refresh.

## Reference data (enrichment Phases 1–3)

The enrichment layer loads two external reference datasets into Silver, then
builds the Gold `dim_port` and `dim_maritime_area` dimensions from them.

| Table | Layer | Source | Rows |
|---|---|---|---|
| `silver_ports` | Silver | Upply seaports + a UN/LOCODE supplement | 14,816 |
| `silver_maritime_areas` | Silver | Marine Regions EEZ + country union v4 | 328 |
| `dim_port` | Gold | built from `silver_ports` | 14,816 |
| `dim_maritime_area` | Gold | built from `silver_maritime_areas` | 328 |

```bat
:: stop the daemon first: reference loading needs the warehouse write lock
python reference.py --load

:: validate the existing tables without writing
python reference.py --check

:: reload even when the source files are unchanged
python reference.py --load --force
```

Reference loading is separate from the minute-by-minute transform, so the
25 MB shapefile is not re-read on every cycle. A SHA-256 check skips tables
whose source files have not changed. The first load installs the DuckDB
`spatial` extension once; later runs only load it.

Port-reference freshness is content-based. `dim_port` is fingerprinted from the
columns enrichment reads (code, name, country and coordinates), so a reload that
changes ports without advancing `source_loaded_at` still re-enriches position
proximity, port calls and daily activity. A timestamp-only refresh does not
force a rebuild. After a bulk area reload, `reference.py` rebuilds the RTREE
spatial index on `silver_maritime_areas` inside the same transaction.

`transform.py` builds `dim_port` from `silver_ports` and `dim_maritime_area`
from `silver_maritime_areas` on every run (even before Bronze exists), and
`publish.py` includes both in the serving DuckDB and Parquet artifacts. Each is
a Type 1 reference dimension with a stable surrogate key and a unique business
key (`port_code` / `source_area_id`). `fact_position_reports` and
`fact_port_calls` reference `dim_port.port_key` **logically** (validated, not a
database FK), because a reference reload can drop a port. `dim_maritime_area`
keeps only the analytical key and attributes — the polygon stays in
`silver_maritime_areas` for Phase 5 point-in-polygon work.

Provenance, licenses and checksums are in
[`datasets/README.md`](datasets/README.md); the full Phase 1-10 record and
validation results are in [`docs/ENRICHMENT.md`](docs/ENRICHMENT.md).

## Position movement enrichment (enrichment Phase 4)

`fact_position_reports` now carries derived movement metrics for consecutive
reports of the same MMSI: the previous position and timestamp, elapsed time,
Haversine distance, calculated speed, speed difference, signed course change,
and signal-gap / invalid-movement flags. The original AIS measurements are
never overwritten.

Two thresholds are configurable in `.env`:

| Variable | Default | Meaning |
|---|---|---|
| `AIS_GAP_THRESHOLD_MINUTES` | `30.0` | elapsed minutes above which `is_signal_gap` is true |
| `AIS_MAX_PLAUSIBLE_SPEED_KNOTS` | `60.0` | derived speed above which `is_invalid_movement` is true |

The transform recomputes movement for **every fact of an affected MMSI**, so a
late-arriving report also repairs the predecessor of the row that follows it.
An existing warehouse is backfilled once, tracked by the
`position_movement_v1` marker in `transform_state`; `--full-refresh` rebuilds
the metrics from Bronze.

```sql
SELECT mmsi, timestamp_utc, distance_from_previous_nm,
       calculated_speed_knots, speed_over_ground,
       course_change_degrees, is_signal_gap, is_invalid_movement
FROM fact_position_reports
WHERE is_invalid_movement
ORDER BY calculated_speed_knots DESC;
```

## Maritime spatial enrichment (enrichment Phase 5)

`fact_position_reports.maritime_area_key` links each position to the Marine
Regions area that contains it. The match is a point-in-polygon operation
(`ST_Covers`) against the geometry kept in `silver_maritime_areas`; Gold stores
only the key.

- **Overlaps are deterministic:** the smallest `area_km2` wins, with
  `source_area_id` as the tie-break.
- **Invalid coordinates and points outside every polygon** get `NULL`; no
  fallback area is invented.
- New facts are enriched incrementally. Existing facts are backfilled once
  (`position_maritime_area_v1`), and a reference reload re-enriches all facts so
  stale keys are cleared or reassigned.
- The key is a logical reference, not a database foreign key. The transform
  quality check reports `orphan_keys` and `invalid_coordinates_with_key`.

```sql
SELECT d.area_name, d.pol_type, count(*) AS reports
FROM fact_position_reports f
JOIN dim_maritime_area d USING (maritime_area_key)
GROUP BY 1, 2
ORDER BY 3 DESC;
```

## Vessel activity segmentation (enrichment Phase 6)

`fact_vessel_activity` turns individual position reports into derived
movement/activity segments. One row is a consecutive run of observations for
one vessel with the same state — not an individual AIS observation.

States are `STATIONARY`, `SLOW_MOVEMENT`, `MOVING`, `HIGH_SPEED`, `SIGNAL_GAP`
and `UNKNOWN`. A signal-gap observation starts its own segment, so a segment
never spans an unreported period. Each segment carries its start/end position
and timestamp, duration, distance, average and maximum speed, position count
and signal-gap count.

Three boundaries are configurable in `.env`:

| Variable | Default | Meaning |
|---|---|---|
| `AIS_ACTIVITY_STATIONARY_MAX_KNOTS` | `0.5` | upper bound of `STATIONARY` |
| `AIS_ACTIVITY_SLOW_MAX_KNOTS` | `3.0` | upper bound of `SLOW_MOVEMENT` |
| `AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS` | `15.0` | upper bound of `MOVING`; above it is `HIGH_SPEED` |

A normal run rebuilds every segment of the vessels that received new facts, so
a late-arriving report can reorder their history. Existing facts are backfilled
once (`vessel_activity_v1` marker); changing an activity threshold re-segments
every vessel.

> Activity classification uses Phase 4's `is_signal_gap`. If you change
> `AIS_GAP_THRESHOLD_MINUTES`, run `--full-refresh` (or let the affected
> vessels receive new facts) so the underlying gap flags are recomputed.

```sql
SELECT mmsi, activity_state, activity_start_timestamp,
       activity_end_timestamp, duration_minutes, distance_nm,
       average_speed_knots, max_speed_knots, position_count
FROM fact_vessel_activity
ORDER BY mmsi, activity_start_timestamp;
```

## Port detection and port calls (enrichment Phase 7)

`fact_port_calls` turns position reports into inferred vessel visits. A visit
needs **continuous presence** near one port for at least a minimum dwell, not
just a single position inside the radius. Leaving and re-entering, or moving to
a different port area, starts a new call. In a dense terminal cluster, two
contiguous runs whose ports are close together merge into one visit, so berth
drift between terminals does not fragment a stay; an observed departure outside
every radius is never merged.

Every position fact also carries the lower-level observation: the nearest
`port_key` inside the radius, `distance_to_port_nm`, and `within_port_radius`.

Four thresholds are configurable in `.env`:

| Variable | Default | Meaning |
|---|---|---|
| `AIS_PORT_DETECTION_RADIUS_NM` | `3.0` | maximum distance from a port to count as inside it |
| `AIS_MIN_PORT_DWELL_MINUTES` | `10.0` | minimum observed presence for a run to become a call |
| `AIS_PORT_AREA_RADIUS_NM` | `5.0` | merge contiguous runs when their ports are at most this far apart |
| `AIS_DESTINATION_MATCH_RADIUS_NM` | `15.0` | destination-distance fallback, restricted to the same country; `0` disables it |

> The defaults are tuned to the short Singapore validation snapshot (~25
> minutes). For production traffic, raise `AIS_MIN_PORT_DWELL_MINUTES` — a real
> port stay is hours, not minutes.

Each call records arrival/departure timestamps and positions, duration, closest
approach, number of inside positions, average and maximum speed, a confidence
level (`HIGH`/`MEDIUM`/`LOW`), an `is_open` flag for a visit cut off by the end
of the data, and a `destination_match_status` comparing the reported voyage
destination with the detected port (`MATCHED`/`UNMATCHED`/`MISSING`/
`INVALID_FORMAT`). The destination is resolved to a reference port, so a broad
code such as `SGSIN` matches a terminal such as `SGTPG` when they are in the
same country and within `AIS_DESTINATION_MATCH_RADIUS_NM`. The status is
evidence only; it never overrides the spatial detection.

A normal run rebuilds every call of the vessels that received new facts.
Existing facts are backfilled once (`position_port_v1` and `port_calls_v2`
markers). Changing the detection radius, port area or reference re-enriches
positions; changing only the dwell, area or destination radius rebuilds calls
without re-running the spatial match.

```sql
SELECT d.vessel_name, p.port_code, p.port_name,
       c.arrival_timestamp, c.departure_timestamp,
       round(c.duration_minutes, 1) AS minutes,
       c.positions_inside_port, c.confidence_level,
       c.is_open, c.destination_match_status
FROM fact_port_calls c
JOIN dim_vessel d USING (mmsi)
JOIN dim_port p USING (port_key)
ORDER BY c.arrival_timestamp DESC;
```

## Daily vessel activity and calendar (enrichment Phase 8)

`fact_daily_vessel_activity` rolls the position, activity and port-call evidence
up to one row per **vessel per UTC day**. A row exists only when the vessel had
at least one position that day. It carries:

- `position_count`, within-day `distance_traveled_nm`, and average/maximum
  reported speed;
- `moving_minutes`, `stationary_minutes`, `slow_movement_minutes` and
  `high_speed_minutes`, prorated from the Phase 6 segments across midnight;
- `signal_gap_minutes` from the Phase 4 gap intervals, also prorated;
- `port_calls_count` and `unique_ports_visited`, counted by **arrival** date.

The day's first observation keeps the distance from the previous day, so the
cross-midnight leg is not attributed to either day. Activity time and gap time
are split at midnight, so each day receives only the minutes that actually
elapsed in it.

`dim_date` is a locally generated calendar dimension, one row per day, with a
`YYYYMMDD` integer key, English month/day names, ISO week and ISO day-of-week
(Monday = 1, Sunday = 7), and an `is_weekend` flag. The range is configurable:

| Variable | Default | Meaning |
|---|---|---|
| `AIS_DATE_DIM_START` | `2000-01-01` | first day of the generated calendar |
| `AIS_DATE_DIM_END` | `2100-12-31` | last day of the generated calendar |

A normal run rebuilds the daily history of the vessels that received new facts;
a late-arriving position can change any day of that vessel. Existing facts are
backfilled once (`dim_date_v1` and `daily_activity_v1` markers). Changing an
activity threshold, the port radius/dwell, the port reference or the date range
rebuilds every daily row.

```sql
SELECT d.date, d.day_name, d.is_weekend,
       a.position_count,
       round(a.distance_traveled_nm, 2) AS nm,
       round(a.moving_minutes, 1)       AS moving_min,
       round(a.signal_gap_minutes, 1)   AS gap_min,
       a.port_calls_count,
       round(a.average_speed_knots, 2)  AS avg_kn
FROM fact_daily_vessel_activity a
JOIN dim_date d USING (date_key)
JOIN dim_vessel v USING (mmsi)
WHERE v.vessel_name = 'BYD JINAN'
ORDER BY d.date;
```

## Data quality audit (enrichment Phase 9)

`quality.py` runs a read-only integrity audit over the finished star schema. The
per-phase validators check each table as it is built; this audit adds the
cross-cutting checks from the Phase 9 specification and can target either the
warehouse or the serving copy. It never writes.

```bat
:: recommended: audit the serving copy (safe while the daemon runs)
python quality.py --db data\maritime_serving.duckdb

:: audit the warehouse and save the full report
python quality.py --db data\maritime_prod.duckdb --json report.json

:: run the audit as part of a transform
python transform.py --db data\maritime_prod.duckdb --quality-report
```

The 30 checks cover:

| Category | Checks | Examples |
|---|---|---|
| Referential integrity | 9 | `fact_port_calls.port_key -> dim_port`, `maritime_area_key -> dim_maritime_area`, every fact's `mmsi -> dim_vessel` |
| Uniqueness | 6 | `dim_port.port_code`, `dim_maritime_area.source_area_id`, `fact_port_calls.port_call_key`, the daily `(mmsi, date_key)` grain |
| Temporal integrity | 4 | `arrival < departure`, `previous_timestamp <= timestamp`, `elapsed_seconds >= 0` |
| Geographic integrity | 6 | latitude/longitude ranges on positions, port calls, activity, ports, areas and AtoN |
| Movement integrity | 5 | impossible speeds/distances, zero-time jumps, flagged anomalies, flag consistency |

The overall status is `PASS`, `WARN`, `FAIL` or `SKIP`:

- `FAIL` — a real integrity violation; the CLI exits `1`.
- `WARN` — only the movement anomalies Phase 4 intentionally keeps and flags.
- `PASS` — every check is clean.
- `SKIP` — the required tables do not exist yet (a partially built database).

The flag-consistency check uses `AIS_MAX_PLAUSIBLE_SPEED_KNOTS`. Run the audit
after a transform, or pass `--max-plausible-speed-knots`, so stored flags and
the audit share the same ceiling. The live warehouse and serving copy both
report `PASS` with 30/30 checks and 0 violations.

## Analytical validation (enrichment Phase 10)

`analytics.py` proves the finished model answers the specification's analytical
questions. It runs 17 named, read-only queries grouped into five sections and
prints a compact report. It adds no tables and changes no pipeline behaviour.

```bat
:: recommended: run against the serving copy (safe while the daemon runs)
python analytics.py --db data\maritime_serving.duckdb

:: save the full report, or run one section
python analytics.py --db data\maritime_prod.duckdb --json report.json
python analytics.py --section ports --section voyages --limit 20
```

| Section | Questions answered |
|---|---|
| `vessel_movement` | distance per vessel, most active, longest stationary, most AIS gaps |
| `maritime_traffic` | observations per maritime area, unique vessels per area, traffic by day |
| `ports` | visits per port, vessels behind each call, dwell time, repeat visits |
| `voyages` | reported destinations, destination presence, hours between port calls |
| `data_quality` | destination matches, area coverage, significant speed differences |

The overall status is `PASS` (every query ran), `PARTIAL` (some tables are
missing) or `SKIP` (the database is empty). An `EMPTY` result for one question
is valid — the short Singapore snapshot has no AIS gaps, no repeat port visits
and no two-call vessels — and does not lower the status. `--limit` controls how
many rows are printed; every query is still fully evaluated so the true row
count is reported. The live warehouse and serving copy both return `PASS` with
17/17 queries.

## Retention and maintenance (hardening Phase 5)

`maintenance.py` reports where the warehouse space goes and, only when asked,
prunes old Bronze rows. With no action flag it is read-only and changes nothing.
It never runs automatically, and the default retention policy keeps every row.

```bat
:: report only: file/WAL size, reusable blocks, Bronze/DLQ range, watermark
python maintenance.py

:: preview a 30-day prune without deleting anything
python maintenance.py --prune-bronze --dry-run

:: delete Bronze rows older than 30 days (asks first)
python maintenance.py --prune-bronze

:: non-interactive, e.g. from a scheduler
python maintenance.py --prune-bronze --days 14 --yes

:: flush the write-ahead log into the database file
python maintenance.py --checkpoint
```

The daemon must be stopped: DuckDB grants one read-write process per database
file, and the report's read-only connection is refused while the daemon holds
it. Pruning is watermark-safe: it never deletes a row at or after
`transform_state.last_received_at`, so unprocessed Bronze is preserved. If the
watermark is older than the requested cutoff, the cutoff is clamped to the
watermark; if Bronze has rows and no watermark exists, the command refuses.
A prune is followed by `CHECKPOINT`.

`CHECKPOINT` flushes the WAL; it does not shrink the database file. DuckDB
frees deleted blocks for reuse (`PRAGMA database_size` shows them as free) but
does not compact the file, and `VACUUM` does not reclaim file size in 1.5.6, so
the CLI does not offer it. Reclaiming file size needs an export/rebuild.
Pruning is irreversible: `transform.py --full-refresh` can only rebuild from
the Bronze rows that still exist. `dead_letter_queue` is reported but not
pruned.

## Long-run validation (hardening Phase 6)

`soak.py` is an offline, deterministic harness. It generates synthetic
Singapore, Rotterdam, Houston and Shanghai traffic, runs many incremental
transform cycles with an outage/catch-up, prunes Bronze safely, publishes a
serving artifact and audits the result. It then rebuilds the same fixture with
one `--full-refresh` transform and compares every Gold table.

```bat
:: 3 days, 4 regions, temporary database
python soak.py

:: keep the database and write the full JSON report
python soak.py --db soak.duckdb --keep --report soak_report.json

:: larger run
python soak.py --days 7 --vessels-per-region 3
```

It never starts the daemon, never reads the API key and refuses the live
warehouse/serving paths. The report lists every acceptance criterion; a run is
`PASS` only when the transform cycles, quality audit, analytics report, port
calls, maritime-area coverage, serving publish, watermark-safe prune and
incremental-vs-full-refresh comparison all pass.

The companion [`docs/SOAK_RUNBOOK.md`](docs/SOAK_RUNBOOK.md) covers the
operational multi-day/multi-region live soak: pre-flight, bounding boxes,
monitoring cadence, acceptance criteria, failure handling, shutdown and
security.

## Maintenance commands

```bat
:: transform + publish once (the daemon must be stopped: it holds the write lock)
python transform.py --publish

:: rebuild Silver/Gold from all Bronze
python transform.py --full-refresh --publish

:: report warehouse size and opt-in Bronze retention (see above)
python maintenance.py

:: wipe all runtime data (asks first; use --dry-run to preview)
python reset_data.py --dry-run
python reset_data.py
```

## Tests

The suite is fully offline and uses temporary databases; it never touches
`data/`.

```bat
python -m unittest discover -s tests -v
```

## Configuration

All settings come from environment variables, loaded from `.env` if present.
`.env.example` documents every option, including batching, retries, bounding
boxes, message types and serving mode. The most important ones:

| Variable | Default | Purpose |
|---|---|---|
| `AISSTREAM_API_KEY` | *(required)* | aisstream.io API key |
| `AIS_DB_PATH` | `data/maritime_prod.duckdb` | warehouse file |
| `AIS_TRANSFORM_INTERVAL_SECONDS` | `60` | Gold refresh cadence; the first refresh runs at startup |
| `AIS_SERVING_MODE` | `duckdb` (`both` in `.env`) | serving artifact format |
| `AIS_BOUNDING_BOXES` | Malacca / Singapore Strait | subscription area |
| `AIS_UPPLY_PORTS_CSV` | `datasets/UPPLY-SEAPORTS.csv` | Upply source file |
| `AIS_UNLOCODE_GLOB` | `datasets/artifacts/release/csv/UNLOCODE CodeListPart*.csv` | UN/LOCODE supplement |
| `AIS_MARITIME_AREAS_SHP` | `datasets/EEZ_land_union_v4_202410/.../*.shp` | Marine Regions source |
| `AIS_ACTIVITY_STATIONARY_MAX_KNOTS` | `0.5` | activity `STATIONARY` upper bound |
| `AIS_ACTIVITY_SLOW_MAX_KNOTS` | `3.0` | activity `SLOW_MOVEMENT` upper bound |
| `AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS` | `15.0` | activity `MOVING` upper bound |
| `AIS_PORT_DETECTION_RADIUS_NM` | `3.0` | port detection radius (nm) |
| `AIS_MIN_PORT_DWELL_MINUTES` | `10.0` | minimum dwell for a port call |
| `AIS_PORT_AREA_RADIUS_NM` | `5.0` | merge contiguous runs within one port area (nm) |
| `AIS_DESTINATION_MATCH_RADIUS_NM` | `15.0` | destination match radius, same country only (nm) |
| `AIS_DATE_DIM_START` | `2000-01-01` | first day of the generated calendar |
| `AIS_DATE_DIM_END` | `2100-12-31` | last day of the generated calendar |

## Notes

- **Keep `.env` private.** It holds the real API key and is git-ignored. Never
  include it in a submission or zip; rotate the key if it was shared.
- **Timestamps are UTC.** Log timestamps use local time, so they can differ from
  the data by the machine's UTC offset — this is expected.
- **Do not open `data/maritime_prod.duckdb` while the daemon runs**, not even
  read-only. Use the serving copy.
- **DuckDB is pinned** to `1.5.6` because the Gold load uses `MERGE INTO`
  (introduced in 1.4.0).
- **Fact keys are run-scoped.** `report_id`, `voyage_id`, `activity_id` and
  `port_call_key` are generated per build; `activity_id` and `port_call_key` are
  reassigned whenever a vessel's derived history is rebuilt, and
  `--full-refresh` reassigns every fact key. Do not store them across runs.
  Reference a port call by `(mmsi, port_key, arrival_timestamp)` and an activity
  segment by `(mmsi, activity_start_timestamp, activity_state)` instead.
  Dimension keys (`port_key`, `maritime_area_key`, `date_key`) are stable.
- **Known limitations** — missing `voyage_id`/`created_at` on
  `fact_position_reports`, whole-vessel rebuild cost and out-of-order
  timestamps — are recorded in
  [`docs/IMPLEMENTATION_NOTES.md` §24](docs/IMPLEMENTATION_NOTES.md#24-known-limitations-and-production-hardening)
  with the planned hardening phase for each. Port jitter and broad destination
  codes were addressed in Phase 2, reference freshness in Phase 4, Bronze
  retention is now the opt-in `maintenance.py` command (Phase 5), and the
  long-run multi-day/multi-region validation is `soak.py` plus the
  [`soak runbook`](docs/SOAK_RUNBOOK.md) (Phase 6).

## Documentation

- [`docs/ais_pipeline_specification.md`](docs/ais_pipeline_specification.md) — original specification
- [`docs/AIS Enrichment Pipeline Specification.md`](docs/AIS%20Enrichment%20Pipeline%20Specification.md) — enrichment spec and phase plan
- [`docs/ENRICHMENT.md`](docs/ENRICHMENT.md) - enrichment implementation record (Phases 1-10 plus hardening §15-§18)
- [`docs/SOAK_RUNBOOK.md`](docs/SOAK_RUNBOOK.md) — offline soak harness and live multi-day/multi-region runbook
- [`docs/IMPLEMENTATION_NOTES.md`](docs/IMPLEMENTATION_NOTES.md) — design record, deviations, gotchas
- [`docs/STAR_SCHEMA.md`](docs/STAR_SCHEMA.md) — Gold table reference
- [`datasets/README.md`](datasets/README.md) — external source provenance, licenses and checksums
