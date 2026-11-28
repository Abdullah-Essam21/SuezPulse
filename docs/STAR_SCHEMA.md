# Star Schema

The **Gold** layer of the maritime AIS pipeline — ten tables you query from a
dashboard or notebook.

All ten are published to the Gold serving artifact, so anything here can be
read from either `data/maritime_prod.duckdb` (the warehouse) or
`data/maritime_serving.duckdb` / the `data/serving/` Parquet folder (the
read-only copies).

---

## The star

```
                    ┌──────────────────────┐
                    │      dim_vessel      │   the SHIPS
                    │  PK  mmsi            │   one row per vessel
                    └───────────┬──────────┘
                                │
        ┌───────────────────────┼───────────────────────┐
        │ mmsi (FK)             │ mmsi (FK)             │ mmsi (FK)
        ▼                       ▼                       ▼
┌──────────────────────┐ ┌──────────────────────┐ ┌──────────────────────┐
│ fact_position_reports│ │ fact_voyage_updates  │ │ fact_vessel_activity │
│  where a ship was    │ │  where a ship is     │ │  what a ship was     │
│  (high frequency)    │ │  GOING               │ │  DOING (segments)    │
└──────────┬───────────┘ └──────────────────────┘ └──────────────────────┘
           │ mmsi (FK)
           ▼
┌──────────────────────┐
│   fact_port_calls    │   inferred VISITS to ports
│  arrivals/departures │   (derived from position runs)
└──────────────────────┘

┌────────────────────────────────────────────────────────────────────────┐
│  fact_daily_vessel_activity   one row per vessel per UTC day           │
│  positions, distance, activity/gap minutes, port calls, speeds         │
│  mmsi (FK) -> dim_vessel       date_key (logical) -> dim_date          │
└────────────────────────────────────────────────────────────────────────┘

   ┌──────────────────────────┐
   │        dim_date          │   the CALENDAR (generated locally)
   │  PK  date_key (YYYYMMDD) │   referenced logically by
   │  UQ  date                │   fact_daily_vessel_activity.date_key
   └──────────────────────────┘

   ┌──────────────────────────┐
   │  dim_aid_to_navigation   │   the NAVIGATION MARKS (buoys, beacons)
   │  PK  mmsi                │   standalone - NOT joined to the facts,
   └──────────────────────────┘   and never mixed into dim_vessel

   ┌──────────────────────────┐
   │        dim_port          │   the PORTS (UN/LOCODE reference)
   │  PK  port_key            │   referenced logically by
   │  UQ  port_code           │   fact_position_reports.port_key and
   └──────────────────────────┘   fact_port_calls.port_key

   ┌──────────────────────────┐
   │    dim_maritime_area     │   the MARITIME AREAS (Marine Regions)
   │  PK  maritime_area_key   │   referenced logically by
   │  UQ  source_area_id      │   fact_position_reports.maritime_area_key
   └──────────────────────────┘
```

**In one sentence:** vessels are the centre, their positions, voyage plans,
derived activity segments, inferred port visits and daily roll-ups are the
facts, and navigational marks, ports, maritime areas and the calendar live in
their own separate reference dimensions.

---

## Dimensions

### `dim_vessel` — one row per ship

Slowly Changing Dimension **Type 1**: the newest report wins, older reports
never overwrite newer ones.

| Column | Type | Notes |
|---|---|---|
| `mmsi` | VARCHAR | **primary key** — the vessel's identity |
| `imo` | INTEGER | from Class A static only |
| `vessel_name` | VARCHAR | |
| `call_sign` | VARCHAR | |
| `vessel_type_code` | INTEGER | 70 = cargo, 80 = tanker, … |
| `length_meters` | FLOAT | |
| `width_meters` | FLOAT | |
| `updated_at` | TIMESTAMP | when the *static* identity last changed |
| `destination` | VARCHAR | **latest** known voyage destination |
| `eta_resolved_at` | TIMESTAMP | **latest** ETA (year inferred — see below) |
| `draught_meters` | FLOAT | **latest** known draught |
| `voyage_updated_at` | TIMESTAMP | when the *voyage* last changed |

> The last four columns are a **cache of the current voyage state**, kept here
> so a dashboard never has to scan history. The full history is in
> `fact_voyage_updates`.

### `dim_aid_to_navigation` — one row per navigational mark

Buoys, beacons, lighthouses. These are **not vessels** and are deliberately kept
out of `dim_vessel` so vessel counts and averages stay honest.

| Column | Type | Notes |
|---|---|---|
| `mmsi` | VARCHAR | **primary key** (AtoN IDs are in the 99xxxxxxx range) |
| `name` | VARCHAR | `'@'`-only names (AIS padding) are stored as NULL |
| `name_extension` | VARCHAR | |
| `aton_type_code` | INTEGER | AtoN type |
| `type_code` | INTEGER | |
| `epfd_fix_type` | INTEGER | position-fixing method |
| `latitude` | DOUBLE | |
| `longitude` | DOUBLE | |
| `position_accuracy` | BOOLEAN | |
| `length_meters` | FLOAT | NULL (not 0) when not reported |
| `width_meters` | FLOAT | NULL (not 0) when not reported |
| `off_position` | BOOLEAN | |
| `virtual_aton` | BOOLEAN | |
| `updated_at` | TIMESTAMP | |

> The live feed does not currently relay AtoN messages, so in practice this
> table is empty. It is defined and loaded so it fills automatically if that
> changes.

### `dim_port` — one row per UN/LOCODE port

The port reference dimension. It mirrors the `silver_ports` reference snapshot
(Upply primary + UN/LOCODE supplement) and is built by `25_port_dimension.sql`.
It is a **Type 1** dimension: the current value wins and no history is kept.

| Column | Type | Notes |
|---|---|---|
| `port_key` | BIGINT | **primary key** — stable surrogate from `seq_dim_port` |
| `port_code` | VARCHAR | **unique business key**, `^[A-Z]{2}[A-Z0-9]{3}$` (UN/LOCODE) |
| `port_name` | VARCHAR | whitespace-normalized, NULL when the source has none |
| `country_code` | VARCHAR | two-letter code |
| `zone_code` | VARCHAR | Upply zone (NULL for UN/LOCODE rows) |
| `latitude` | DOUBLE | decimal degrees, −90..90 |
| `longitude` | DOUBLE | decimal degrees, −180..180 |
| `source` | VARCHAR | `upply` or `unlocode` |
| `source_version` | VARCHAR | `sha256:<prefix>` of the source file(s) |
| `source_loaded_at` | TIMESTAMP | when the reference snapshot was loaded |
| `effective_from` | TIMESTAMP | when the current value took effect |
| `effective_to` | TIMESTAMP | **always NULL** — Type 1 placeholder for Type 2 |
| `is_current` | BOOLEAN | **always TRUE** — Type 1 placeholder for Type 2 |

> `port_key` stays stable across incremental reloads: only genuinely new port
> codes get a new key. `effective_from` / `effective_to` / `is_current` follow
> the spec's suggested schema but are Type 1 placeholders, leaving room for a
> future Type 2 upgrade without changing the key.
>
> `fact_position_reports.port_key` (Phase 7 proximity) and
> `fact_port_calls.port_key` reference this dimension **logically**, not through
> a database foreign key.

### `dim_maritime_area` — one row per source maritime area

The maritime-area reference dimension. It mirrors the `silver_maritime_areas`
reference snapshot (Marine Regions EEZ + country union v4) and is built by
`26_maritime_area_dimension.sql`. It is a **Type 1** dimension: the current
version wins and no boundary history is kept.

| Column | Type | Notes |
|---|---|---|
| `maritime_area_key` | BIGINT | **primary key** — stable surrogate from `seq_dim_maritime_area` |
| `source_area_id` | VARCHAR | **unique business key** — `MRGID_EEZ` or `UNION:<name>` |
| `area_name` | VARCHAR | source `UNION` name, whitespace-normalized |
| `country_code` | VARCHAR | ISO 3166-1 **alpha-3** (`ISO_TER1`); NULL for 35 features |
| `territory_name` | VARCHAR | source `TERRITORY1` |
| `sovereign_name` | VARCHAR | source `SOVEREIGN1` |
| `sovereign_iso3` | VARCHAR | source `ISO_SOV1` |
| `pol_type` | VARCHAR | source `POL_TYPE` |
| `area_km2` | BIGINT | source `AREA_KM2` |
| `centroid_lat` / `centroid_lon` | DOUBLE | source `Y_1` / `x_1` |
| `source` | VARCHAR | `marine_regions` |
| `source_version` | VARCHAR | `eez_land_union_v4_202410+sha256:<prefix>` |
| `source_loaded_at` | TIMESTAMP | when the reference snapshot was loaded |
| `effective_from` | TIMESTAMP | when the current value took effect |
| `effective_to` | TIMESTAMP | **always NULL** — Type 1 placeholder for Type 2 |
| `is_current` | BOOLEAN | **always TRUE** — Type 1 placeholder for Type 2 |

> **Geometry is not stored here.** The polygon stays in
> `silver_maritime_areas`, which keeps the RTREE spatial index. Phase 5
> point-in-polygon work runs against Silver; Gold only needs the analytical key
> and descriptive attributes, which keeps the serving artifact small.
>
> `maritime_area_key` stays stable across incremental reloads. `country_code`
> is the 3-letter ISO code from the source, unlike `dim_port.country_code`
> (2-letter). The product is a union of land and EEZ boundaries, **not** a legal
> territorial-sea/EEZ/high-seas classification, so the neutral
> `maritime_area` name is used throughout.
>
> `fact_position_reports.maritime_area_key` is a **logical** reference to this
> dimension. It is not a database foreign key: DuckDB cannot add a constraint
> with `ALTER TABLE`, so a fresh database and an upgraded one would diverge.
> Phase 5 assigns the key by point-in-polygon, leaves it `NULL` when there is no
> match, and validates referential integrity in the transform's quality check.

### `dim_date` — one row per calendar day

A deterministic calendar dimension generated locally by
`36_date_dimension.sql` for an inclusive, configurable range (default
**2000-01-01 .. 2100-12-31**). No download or external reference is involved.

| Column | Type | Notes |
|---|---|---|
| `date_key` | INTEGER | **primary key** — `YYYYMMDD` (e.g. `20261016`) |
| `date` | DATE | **unique** calendar date |
| `year` | INTEGER | |
| `quarter` | INTEGER | `1..4` |
| `month` | INTEGER | `1..12` |
| `month_name` | VARCHAR | English month name |
| `week` | INTEGER | **ISO 8601** week, `1..53` |
| `day_of_month` | INTEGER | `1..31` |
| `day_of_week` | INTEGER | **ISO 8601**: Monday `1` … Sunday `7` |
| `day_name` | VARCHAR | English day name |
| `is_weekend` | BOOLEAN | Saturday or Sunday |

> The dimension is only regenerated when the configured range changes, the
> `dim_date_v1` marker is missing, the table is empty, or its row count/min/max
> no longer match the range. `date_key` therefore stays stable across ordinary
> incremental runs. `fact_daily_vessel_activity.date_key` is a **logical**
> reference, validated by the transform, not a database FK.

---

## Facts

### `fact_position_reports` — where a vessel was, at a moment in time

The high-frequency table. One row per accepted position report, from **both**
transponder classes.

| Column | Type | Notes |
|---|---|---|
| `report_id` | BIGINT | sequence-generated, unique |
| `mmsi` | VARCHAR | **foreign key** → `dim_vessel.mmsi` |
| `timestamp_utc` | TIMESTAMP | when the position was taken |
| `latitude` | DOUBLE | |
| `longitude` | DOUBLE | |
| `speed_over_ground` | FLOAT | knots |
| `course_over_ground` | FLOAT | degrees |
| `true_heading` | INTEGER | degrees |
| `navigational_status_code` | INTEGER | NULL for Class B (the field doesn't exist there) |
| `transponder_class` | VARCHAR | **`'A'`** (types 1/2/3) or **`'B'`** (types 18/19) |
| `position_source` | VARCHAR | the exact AIS message type it came from |
| `previous_timestamp_utc` | TIMESTAMP | timestamp of the previous accepted report for the same MMSI |
| `previous_latitude` | DOUBLE | latitude of the previous report |
| `previous_longitude` | DOUBLE | longitude of the previous report |
| `elapsed_seconds` | DOUBLE | `timestamp_utc - previous_timestamp_utc` |
| `distance_from_previous_nm` | DOUBLE | Haversine distance from the previous report (nautical miles) |
| `calculated_speed_knots` | DOUBLE | `distance_from_previous_nm / (elapsed_seconds / 3600)` |
| `speed_difference_knots` | DOUBLE | `calculated_speed_knots - speed_over_ground` |
| `course_change_degrees` | DOUBLE | signed shortest turn in `[-180, 180)` |
| `is_signal_gap` | BOOLEAN | `elapsed_seconds > AIS_GAP_THRESHOLD_MINUTES * 60` |
| `is_invalid_movement` | BOOLEAN | impossible duration, zero-time jump, or speed above `AIS_MAX_PLAUSIBLE_SPEED_KNOTS` |
| `maritime_area_key` | BIGINT | **logical reference** → `dim_maritime_area.maritime_area_key`; `NULL` when unmatched |
| `port_key` | BIGINT | **logical reference** → `dim_port.port_key` of the nearest port inside the detection radius; `NULL` when outside |
| `distance_to_port_nm` | DOUBLE | Haversine distance to that port; `NULL` when outside |
| `within_port_radius` | BOOLEAN | `TRUE` when a port is inside `AIS_PORT_DETECTION_RADIUS_NM` |

Sentinel values are **nulled, not stored**: speed ≥ 102.2, course ≥ 360, heading
outside 0–359, rate-of-turn −128, and coordinates at 91.0 / 181.0 all mean
"not available" in AIS.

#### Movement enrichment (Phase 4)

The ten movement columns are **derived** from consecutive accepted reports for
the same MMSI. The original AIS measurements (`speed_over_ground`,
`course_over_ground`, coordinates, timestamps) are never overwritten.

- The first observation of an MMSI has no predecessor, so the previous
  timestamp and coordinates, elapsed time, distance, calculated speed, speed
  difference and course change are `NULL`, while both flags are `FALSE`.
- Distance uses the Haversine formula with an Earth radius of **3,440.065
  nautical miles**.
- `calculated_speed_knots` is `NULL` when the elapsed time is zero or negative;
  `speed_difference_knots` is `NULL` when either speed is unavailable.
- `course_change_degrees` is the signed shortest turn, so a change from 350° to
  10° is `+20`, not `-340`.
- `is_signal_gap` and `is_invalid_movement` are analytical flags, not data
  quality failures. Impossible jumps are kept and flagged so the original
  observation is preserved.
- Movement is recomputed for **every fact of an affected MMSI**, so a
  late-arriving report also repairs the predecessor of the row that follows it.
  Legacy rows are backfilled once, tracked by the
  `position_movement_v1` marker in `transform_state`.

#### Spatial enrichment (Phase 5)

`maritime_area_key` is assigned by a point-in-polygon match against
`silver_maritime_areas`. The original AIS measurements are untouched.

- A valid coordinate becomes `POINT(longitude, latitude)` and is tested with
  `ST_Covers`, so a point exactly on a polygon boundary still matches.
- **Overlaps are resolved deterministically:** the smallest `area_km2` wins,
  with `source_area_id` as the tie-break. Marine Regions unions can overlap
  (joint regimes, overlapping claims), so a point may be inside several
  polygons.
- Invalid or missing coordinates, and valid points outside every polygon, get
  `maritime_area_key = NULL`. No value is invented.
- New facts are enriched incrementally. Legacy facts are backfilled once
  (`position_maritime_area_v1` marker). A reference reload changes the stored
  load timestamp, which triggers a full re-enrichment so stale keys are cleared
  or reassigned.
- The key is a **logical** reference, not a database foreign key. Referential
  integrity is checked by the transform (`orphan_keys`,
  `invalid_coordinates_with_key`).

#### Port proximity (Phase 7)

`port_key`, `distance_to_port_nm` and `within_port_radius` record the
lower-level spatial observation used to infer port calls. They are **derived**;
the original AIS measurements are untouched.

- A conservative degree bounding box narrows `dim_port` to nearby ports; the
  exact Haversine distance is then computed with the same formula as Phase 4.
- The **nearest** port wins, with `port_key` as the deterministic tie-break.
- Ports outside `AIS_PORT_DETECTION_RADIUS_NM` (default `3.0` nm) are ignored,
  so a fact far from every port gets `NULL`/`NULL`/`FALSE` rather than a
  misleading nearest port hundreds of miles away.
- Invalid or missing coordinates never match.
- New facts are enriched incrementally; legacy facts are backfilled once
  (`position_port_v1` marker). A radius change or a port-reference reload
  re-enriches every fact and clears stale keys.

### `fact_voyage_updates` — where a vessel is going, and how that changed

An **append-only event log**. A row is written **only when a field actually
changes**, so this stays small instead of copying every repeated broadcast.

| Column | Type | Notes |
|---|---|---|
| `voyage_id` | BIGINT | sequence-generated, unique |
| `mmsi` | VARCHAR | **foreign key** → `dim_vessel.mmsi` |
| `reported_at` | TIMESTAMP | when the change was reported |
| `destination` | VARCHAR | carried-forward snapshot |
| `eta_month` / `eta_day` / `eta_hour` / `eta_minute` | INTEGER | raw AIS ETA parts |
| `eta_resolved_at` | TIMESTAMP | ETA with a year attached |
| `draught_meters` | FLOAT | |
| `imo` | INTEGER | |
| `received_at` | TIMESTAMP | when we ingested it |

Two things to know when reading it:

1. Each row is a **complete snapshot** — fields that didn't change are carried
   forward — so any single row is meaningful on its own, no self-join needed.
2. A NULL means **"not restated"**, never "cleared".

> **AIS ETA has no year.** It only carries month/day/hour/minute, so
> `eta_resolved_at` gets one inferred at load time: the current year, unless
> that would put the ETA more than 183 days in the past, in which case it rolls
> forward one year.

### `fact_vessel_activity` — what a vessel was doing, over a period

A **derived** fact. One row is a consecutive run of accepted position reports
for one vessel with the same activity state — **not** an individual AIS
observation. The source positions remain in `fact_position_reports`.

| Column | Type | Notes |
|---|---|---|
| `activity_id` | BIGINT | sequence-generated; reassigned when the vessel is rebuilt |
| `mmsi` | VARCHAR | **foreign key** → `dim_vessel.mmsi` |
| `activity_start_timestamp` | TIMESTAMP | first observation in the segment |
| `activity_end_timestamp` | TIMESTAMP | last observation in the segment |
| `activity_state` | VARCHAR | `STATIONARY`, `SLOW_MOVEMENT`, `MOVING`, `HIGH_SPEED`, `SIGNAL_GAP` or `UNKNOWN` |
| `start_latitude` / `start_longitude` | DOUBLE | position of the first observation |
| `end_latitude` / `end_longitude` | DOUBLE | position of the last observation |
| `duration_minutes` | DOUBLE | `activity_end_timestamp - activity_start_timestamp` |
| `distance_nm` | DOUBLE | Haversine distance travelled **between** the first and last observation |
| `average_speed_knots` | DOUBLE | `distance_nm / (duration_minutes / 60)`; `NULL` for a single-observation segment |
| `max_speed_knots` | DOUBLE | highest reported `speed_over_ground` in the segment |
| `position_count` | BIGINT | observations in the segment |
| `signal_gap_count` | BIGINT | observations flagged `is_signal_gap` |

#### Classification

Each observation is classified from its reported `speed_over_ground`:

| Condition | State |
|---|---|
| `is_signal_gap` is true | `SIGNAL_GAP` |
| speed is `NULL` | `UNKNOWN` |
| `speed <= AIS_ACTIVITY_STATIONARY_MAX_KNOTS` | `STATIONARY` |
| `speed <= AIS_ACTIVITY_SLOW_MAX_KNOTS` | `SLOW_MOVEMENT` |
| `speed <= AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS` | `MOVING` |
| otherwise | `HIGH_SPEED` |

The three boundaries are configuration, not literals in the SQL. The defaults
are **0.5**, **3.0** and **15.0** knots.

#### Segmentation and signal gaps

- Observations are ordered per vessel by `(timestamp_utc, report_id)`. A new
  segment starts at the first observation and whenever `activity_state`
  changes.
- Because a gap observation is classified `SIGNAL_GAP`, a segment never spans
  an unreported period: the gap starts its own segment, and the activity that
  follows starts another.
- `distance_nm` covers movement **inside** the segment. The jump from the
  previous segment's last observation is not attributed to either side, so
  distance and duration are measured over the same interval and average speed
  is internally consistent.
- A one-observation segment has `duration_minutes = 0`, `distance_nm = 0` and
  `average_speed_knots = NULL`.

#### Incremental behaviour

- New facts rebuild **every segment of the affected MMSI**, not just the tail.
  A late-arriving observation can reorder the predecessor chain and move any
  boundary after it.
- Legacy facts are backfilled once, tracked by the `vessel_activity_v1` marker.
- The marker stores a signature of the three thresholds. Changing any threshold
  triggers a full re-segmentation, so old segments never keep a stale state.

### `fact_port_calls` — a vessel's inferred visit to a port

A **derived** fact. One row is one visit, detected from continuous presence
inside the detection radius. Contiguous runs whose ports are close together are
merged into one visit, so berth drift between terminals in the same port area
does not fragment a stay. The source positions remain in
`fact_position_reports`.

| Column | Type | Notes |
|---|---|---|
| `port_call_key` | BIGINT | sequence-generated; reassigned when the vessel is rebuilt |
| `mmsi` | VARCHAR | **foreign key** → `dim_vessel.mmsi` |
| `port_key` | BIGINT | **logical reference** → `dim_port.port_key` |
| `arrival_timestamp` | TIMESTAMP | first in-radius observation of the visit |
| `departure_timestamp` | TIMESTAMP | last in-radius observation of the visit |
| `duration_minutes` | DOUBLE | `departure_timestamp - arrival_timestamp` (includes any merged gap) |
| `arrival_latitude` / `arrival_longitude` | DOUBLE | position of the first observation |
| `departure_latitude` / `departure_longitude` | DOUBLE | position of the last observation |
| `minimum_distance_to_port_nm` | DOUBLE | closest approach during the visit |
| `positions_inside_port` | BIGINT | observations in the visit |
| `average_speed_knots` | DOUBLE | position-weighted mean reported `speed_over_ground` |
| `maximum_speed_knots` | DOUBLE | highest reported `speed_over_ground` |
| `detection_method` | VARCHAR | always `RADIUS_DWELL` |
| `confidence_level` | VARCHAR | `HIGH`, `MEDIUM` or `LOW` |
| `is_open` | BOOLEAN | `TRUE` when no departure was observed |
| `destination_match_status` | VARCHAR | `MATCHED`, `UNMATCHED`, `MISSING` or `INVALID_FORMAT` |
| `created_at` | TIMESTAMP | when the row was derived |

#### Detection

1. Observations are ordered per vessel by `(timestamp_utc, report_id)`.
2. A **presence run** is a maximal consecutive sequence with the same
   `port_key` inside the radius. An outside observation, or a different port,
   ends the run.
3. Two **contiguous** runs (no outside observation between them) merge when
   their ports are at most `AIS_PORT_AREA_RADIUS_NM` apart (default `5.0`).
   The merged visit reports the dominant port and recomputes every metric from
   the underlying runs. A run separated by an outside observation is never
   merged.
4. A visit becomes a call only when its observed dwell is at least
   `AIS_MIN_PORT_DWELL_MINUTES` (default `10.0`). A single observation is an
   open visit with zero observed dwell, so it is not a call.
5. `is_open = TRUE` when the visit reaches the vessel's last observation. The
   departure columns then hold the last known position inside the radius, not
   an observed crossing.

#### Confidence

| Level | Condition |
|---|---|
| `HIGH` | at least 3 observations and maximum reported speed ≤ `AIS_ACTIVITY_SLOW_MAX_KNOTS` (default `3.0`) |
| `MEDIUM` | at least 2 observations, but not `HIGH` |
| `LOW` | a single observation (only with a zero minimum dwell) |

#### Destination validation

The latest voyage destination reported at or before arrival is compared with
the detected port after uppercase/trim/compact-alphanumeric normalization.
The value is also resolved to one reference port (exact code, exact name, or a
5-character code at the start/end of a longer token). `MATCHED` means the
destination names the detected port, resolves to it, or resolves to a
same-country port within `AIS_DESTINATION_MATCH_RADIUS_NM` (default `15.0`);
`UNMATCHED` means it names
something else; `MISSING` means the latest row has no destination (Silver turns
an empty/whitespace value into `NULL`, and an older value is never
resurrected); `INVALID_FORMAT` means the value is punctuation only or longer
than 60 characters. The status is recorded as evidence and **never** overrides
the spatial detection. The same-country guard prevents a broad code such as
`SGSIN` from matching a nearby port across a border.

#### Incremental behaviour

- New facts rebuild **every call of the affected MMSI**, because a new
  observation can open, extend or close its latest visit.
- Legacy facts are backfilled once, tracked by the `port_calls_v2` marker.
- The marker stores a signature of the detection radius, minimum dwell,
  port-area radius, destination-match radius and the port reference load
  timestamp. A detection-radius or reference change re-enriches every
  observation and rebuilds every call; a dwell, area or destination-radius
  change rebuilds calls without re-running the spatial match.

### `fact_daily_vessel_activity` — one row per vessel per UTC day

A **derived** fact that rolls the position, activity and port-call evidence up
to the grain **(vessel, UTC date)**. A row exists only when the vessel has at
least one timestamped position fact on that date.

| Column | Type | Notes |
|---|---|---|
| `date_key` | INTEGER | **logical reference** → `dim_date.date_key` (`YYYYMMDD`) |
| `mmsi` | VARCHAR | **foreign key** → `dim_vessel.mmsi` |
| `position_count` | BIGINT | position facts observed on the date; always ≥ 1 |
| `distance_traveled_nm` | DOUBLE | within-day distance; the cross-midnight leg is excluded |
| `moving_minutes` | DOUBLE | Phase 6 `MOVING` time on the date |
| `stationary_minutes` | DOUBLE | Phase 6 `STATIONARY` time on the date |
| `slow_movement_minutes` | DOUBLE | Phase 6 `SLOW_MOVEMENT` time on the date |
| `high_speed_minutes` | DOUBLE | Phase 6 `HIGH_SPEED` time on the date |
| `signal_gap_minutes` | DOUBLE | Phase 4 unreported time on the date |
| `port_calls_count` | BIGINT | Phase 7 calls whose **arrival** falls on the date |
| `unique_ports_visited` | BIGINT | distinct `port_key` among those calls |
| `average_speed_knots` | DOUBLE | mean reported `speed_over_ground` on the date |
| `maximum_speed_knots` | DOUBLE | highest reported `speed_over_ground` on the date |
| `created_at` | TIMESTAMP | when the row was derived |

#### Daily rules

- **Distance.** `distance_traveled_nm` sums `distance_from_previous_nm` within
  the day. The day's first observation carries the leg from the previous day,
  and that leg is not attributed to either day, so distance and position count
  cover the same interval.
- **Activity minutes.** Phase 6 segments are split at midnight and prorated, so
  a segment that crosses midnight contributes only the minutes that actually
  elapsed in each day. Only `STATIONARY`, `SLOW_MOVEMENT`, `MOVING` and
  `HIGH_SPEED` are timed states; `UNKNOWN` has no duration and `SIGNAL_GAP` is
  not counted as activity.
- **Signal gaps.** `signal_gap_minutes` comes from the Phase 4 interval
  `[previous_timestamp_utc, timestamp_utc]`, split at midnight and prorated. It
  measures the silence itself, not the zero-length `SIGNAL_GAP` segment, so the
  unreported time is never double counted.
- **Port calls.** Calls are counted on the date of `arrival_timestamp`, not on
  departure, so a multi-day visit is attributed to the day it began.
- **Speed.** Average and maximum use the reported `speed_over_ground`, matching
  the Phase 6 classification input. Average is `NULL` when every speed on the
  date is `NULL`.

#### Incremental behaviour

- A normal run rebuilds the daily rows of **every MMSI that received new
  facts**, and for that vessel rebuilds its **whole history**. A late-arriving
  observation can change any day's distance, activity boundary, signal gap or
  port call.
- Legacy facts are backfilled once, tracked by the `daily_activity_v1` marker.
- The marker stores a signature of the three activity thresholds, the port
  radius, the minimum dwell, the port reference load timestamp and the
  `dim_date` range. Changing any of them rebuilds every daily row.
- `--full-refresh` drops the markers and both Phase 8 tables, so the next run
  rebuilds them from scratch.

---

## Relationships

| From | To | Cardinality |
|---|---|---|
| `fact_position_reports.mmsi` | `dim_vessel.mmsi` | many → one |
| `fact_position_reports.maritime_area_key` | `dim_maritime_area.maritime_area_key` | many → one (logical) |
| `fact_position_reports.port_key` | `dim_port.port_key` | many → one (logical) |
| `fact_voyage_updates.mmsi` | `dim_vessel.mmsi` | many → one |
| `fact_vessel_activity.mmsi` | `dim_vessel.mmsi` | many → one |
| `fact_port_calls.mmsi` | `dim_vessel.mmsi` | many → one |
| `fact_port_calls.port_key` | `dim_port.port_key` | many → one (logical) |
| `fact_daily_vessel_activity.mmsi` | `dim_vessel.mmsi` | many → one |
| `fact_daily_vessel_activity.date_key` | `dim_date.date_key` | many → one (logical) |
| `dim_aid_to_navigation` | — | standalone |

`dim_vessel` is the parent of all five fact tables, which is why a vessel row
is always written **before** its facts. `dim_maritime_area`, `dim_port` and
`dim_date` are reference data: they are built independently of the vessel
chain. The first two come from external snapshots; `dim_date` is generated
locally. All three are referenced **logically** — the keys are nullable and are
validated by the transform rather than enforced by a database constraint,
because DuckDB cannot add a foreign key with `ALTER TABLE` and a reference
reload or calendar regeneration can remove a row.

`fact_vessel_activity`, `fact_port_calls` and `fact_daily_vessel_activity` are
derived from `fact_position_reports` (the daily fact also reads the activity
segments and port calls); they have no database relationship to individual
position rows, only to `dim_vessel` (and the logical port/calendar keys).

---

## Keys and identity

Dimension keys are designed to be stable: `port_key` and `maritime_area_key`
survive reference reloads, and `date_key` is the deterministic `YYYYMMDD`
calendar key.

Fact keys are **row identifiers for the current build**, not permanent IDs:

- `report_id` and `voyage_id` are sequence-generated as rows are loaded.
- `activity_id` and `port_call_key` are reassigned whenever that vessel's
  derived history is rebuilt.
- `--full-refresh` reassigns every fact key.

Anything stored outside the warehouse should reference a natural key instead:

| Event | Natural key |
|---|---|
| Port call | `(mmsi, port_key, arrival_timestamp)` |
| Activity segment | `(mmsi, activity_start_timestamp, activity_state)` |
| Position report | `(mmsi, timestamp_utc, report_id)` — `report_id` only disambiguates rows within one build |

The quality audit checks surrogate-key uniqueness. Natural-key uniqueness is
guaranteed by the rebuild grain; it can be promoted to an explicit audit check
in a later phase.

---

## Example queries

Latest known position per vessel:

```sql
SELECT d.vessel_name, f.latitude, f.longitude, f.speed_over_ground
FROM fact_position_reports f
JOIN dim_vessel d USING (mmsi)
QUALIFY row_number() OVER (PARTITION BY f.mmsi ORDER BY f.timestamp_utc DESC) = 1;
```

Voyage history for one ship:

```sql
SELECT v.reported_at, v.destination, v.eta_resolved_at, v.draught_meters
FROM fact_voyage_updates v
JOIN dim_vessel d USING (mmsi)
WHERE d.vessel_name = 'BYD JINAN'
ORDER BY v.reported_at;
```

How many reports came from each transponder class:

```sql
SELECT transponder_class, count(*)
FROM fact_position_reports
GROUP BY 1;
```

Port reference lookup (Phase 2 dimension):

```sql
SELECT port_code, port_name, country_code, zone_code, latitude, longitude
FROM dim_port
WHERE port_code = 'SGSIN';
```

Ports per source, to confirm the Upply + UN/LOCODE merge:

```sql
SELECT source, count(*)
FROM dim_port
GROUP BY 1
ORDER BY 2 DESC;
```

Maritime-area lookup by business key (Phase 3 dimension):

```sql
SELECT source_area_id, area_name, country_code, sovereign_name,
       pol_type, area_km2, centroid_lat, centroid_lon
FROM dim_maritime_area
WHERE source_area_id = '8464';
```

Maritime areas per `pol_type`, to confirm the Marine Regions composition:

```sql
SELECT pol_type, count(*)
FROM dim_maritime_area
GROUP BY 1
ORDER BY 2 DESC;
```

Movement summary per vessel (Phase 4):

```sql
SELECT mmsi,
       count(*)                                                   AS reports,
       count(*) FILTER (WHERE previous_timestamp_utc IS NOT NULL) AS movements,
       round(sum(distance_from_previous_nm), 2)                   AS total_nm,
       round(avg(calculated_speed_knots), 2)                      AS avg_calculated_kn,
       count(*) FILTER (WHERE is_signal_gap)                      AS signal_gaps,
       count(*) FILTER (WHERE is_invalid_movement)                AS invalid_movements
FROM fact_position_reports
GROUP BY 1
ORDER BY total_nm DESC;
```

Largest impossible jumps, with the original reported speed beside the derived
one:

```sql
SELECT mmsi, timestamp_utc, previous_timestamp_utc, elapsed_seconds,
       distance_from_previous_nm, calculated_speed_knots, speed_over_ground
FROM fact_position_reports
WHERE is_invalid_movement
ORDER BY calculated_speed_knots DESC
LIMIT 20;
```

Reports per maritime area (Phase 5 spatial enrichment):

```sql
SELECT d.area_name, d.pol_type, count(*) AS reports
FROM fact_position_reports f
JOIN dim_maritime_area d USING (maritime_area_key)
GROUP BY 1, 2
ORDER BY 3 DESC;
```

Unmatched observations, which are expected for points outside every reference
polygon (and for invalid coordinates):

```sql
SELECT mmsi, timestamp_utc, latitude, longitude
FROM fact_position_reports
WHERE maritime_area_key IS NULL
ORDER BY timestamp_utc;
```

Activity mix per vessel (Phase 6 segmentation):

```sql
SELECT d.vessel_name,
       a.activity_state,
       count(*)                          AS segments,
       round(sum(a.duration_minutes), 1) AS minutes,
       round(sum(a.distance_nm), 2)      AS nm
FROM fact_vessel_activity a
JOIN dim_vessel d USING (mmsi)
GROUP BY 1, 2
ORDER BY minutes DESC;
```

Longest moving segments:

```sql
SELECT mmsi, activity_start_timestamp, activity_end_timestamp,
       round(duration_minutes, 1)     AS minutes,
       round(distance_nm, 2)          AS nm,
       round(average_speed_knots, 2)  AS avg_kn,
       max_speed_knots, position_count
FROM fact_vessel_activity
WHERE activity_state IN ('MOVING', 'HIGH_SPEED')
ORDER BY duration_minutes DESC
LIMIT 20;
```

Port calls per port (Phase 7):

```sql
SELECT p.port_code, p.port_name,
       count(*)                                  AS calls,
       count(*) FILTER (WHERE c.is_open)         AS open_calls,
       round(avg(c.duration_minutes), 1)         AS avg_dwell_min,
       round(max(c.duration_minutes), 1)         AS max_dwell_min,
       round(min(c.minimum_distance_to_port_nm), 3) AS closest_nm
FROM fact_port_calls c
JOIN dim_port p USING (port_key)
GROUP BY 1, 2
ORDER BY calls DESC, 1;
```

Most recent visits with the vessel name and the destination evidence:

```sql
SELECT d.vessel_name, p.port_code, p.port_name,
       c.arrival_timestamp, c.departure_timestamp,
       round(c.duration_minutes, 1) AS minutes,
       c.positions_inside_port, c.confidence_level,
       c.is_open, c.destination_match_status
FROM fact_port_calls c
JOIN dim_vessel d USING (mmsi)
JOIN dim_port p USING (port_key)
ORDER BY c.arrival_timestamp DESC
LIMIT 50;
```

Calls whose reported destination did not name the detected port — review the
coarser-UN/LOCODE and terminal-name cases:

```sql
SELECT c.mmsi, p.port_code, p.port_name, c.arrival_timestamp,
       c.destination_match_status,
       (SELECT v.destination
        FROM fact_voyage_updates v
        WHERE v.mmsi = c.mmsi
          AND v.reported_at <= c.arrival_timestamp
        ORDER BY v.reported_at DESC, v.voyage_id DESC
        LIMIT 1) AS reported_destination
FROM fact_port_calls c
JOIN dim_port p USING (port_key)
WHERE c.destination_match_status IN ('UNMATCHED', 'INVALID_FORMAT')
ORDER BY c.arrival_timestamp DESC;
```

Daily activity for one vessel, joined to the calendar (Phase 8):

```sql
SELECT d.date, d.day_name, d.is_weekend,
       a.position_count,
       round(a.distance_traveled_nm, 2)   AS nm,
       round(a.moving_minutes, 1)         AS moving_min,
       round(a.stationary_minutes, 1)     AS stationary_min,
       round(a.signal_gap_minutes, 1)     AS gap_min,
       a.port_calls_count, a.unique_ports_visited,
       round(a.average_speed_knots, 2)    AS avg_kn,
       round(a.maximum_speed_knots, 2)    AS max_kn
FROM fact_daily_vessel_activity a
JOIN dim_date d USING (date_key)
JOIN dim_vessel v USING (mmsi)
WHERE v.vessel_name = 'BYD JINAN'
ORDER BY d.date;
```

Fleet activity per day, for a trend chart:

```sql
SELECT d.date, d.day_name,
       count(DISTINCT a.mmsi)                    AS active_vessels,
       sum(a.position_count)                     AS positions,
       round(sum(a.distance_traveled_nm), 1)     AS total_nm,
       round(sum(a.moving_minutes + a.slow_movement_minutes
                 + a.high_speed_minutes) / 60.0, 1) AS moving_hours,
       sum(a.port_calls_count)                   AS port_calls
FROM fact_daily_vessel_activity a
JOIN dim_date d USING (date_key)
GROUP BY d.date, d.day_name
ORDER BY d.date;
```

Busiest vessel-days by distance:

```sql
SELECT d.date, v.vessel_name,
       a.position_count,
       round(a.distance_traveled_nm, 1) AS nm,
       round(a.maximum_speed_knots, 1)  AS max_kn
FROM fact_daily_vessel_activity a
JOIN dim_date d USING (date_key)
JOIN dim_vessel v USING (mmsi)
ORDER BY a.distance_traveled_nm DESC
LIMIT 20;
```

Calendar lookup, independent of any fact:

```sql
SELECT date_key, date, year, quarter, month_name, week,
       day_name, day_of_week, is_weekend
FROM dim_date
WHERE date BETWEEN DATE '2026-10-01' AND DATE '2026-10-31'
ORDER BY date_key;
```

---

## Where the data comes from

```
Bronze  raw_ais_stream
   │
   ▼  20_silver_load.sql   (parse + validate + null sentinels)
Silver  silver_position_reports   silver_class_b_positions
        silver_ship_static        silver_class_b_static
        silver_aids_to_navigation
   │
   ▼  30_gold_load.sql     (six ordered steps)
Gold    dim_vessel  →  stub rows  →  fact_position_reports
        →  fact_voyage_updates  →  dim_vessel voyage cache
        →  dim_aid_to_navigation
   │
   ▼  31_position_movement.sql  (Phase 4 derived movement metrics)
Gold    fact_position_reports  (previous position, distance, speed, course change,
                                signal gap and invalid-movement flags)
   │
   ▼  32_position_maritime_area.sql  (Phase 5 point-in-polygon match)
Gold    fact_position_reports  (+ maritime_area_key)
   │
   ▼  33_vessel_activity.sql  (Phase 6 activity segmentation)
Gold    fact_vessel_activity  (states, durations, distances, speeds, counts)
   │
   ▼  34_position_port.sql  (Phase 7 nearest-port proximity)
Gold    fact_position_reports  (+ port_key, distance_to_port_nm,
                                 within_port_radius)
   │
   ▼  35_port_calls.sql  (Phase 7 presence runs and call inference)
Gold    fact_port_calls  (arrivals, departures, dwell, confidence,
                          destination evidence)
   │
   ▼  36_date_dimension.sql  (Phase 8 local calendar)
Gold    dim_date  (YYYYMMDD key, ISO week/day, weekend flag)
   │
   ▼  37_daily_vessel_activity.sql  (Phase 8 vessel-day roll-up)
Gold    fact_daily_vessel_activity  (positions, distance, activity/gap
                                     minutes, port calls, speeds)

External reference files
   │
   ▼  reference.py --load   (SHA-256 skip; separate from the minute loop)
Silver  silver_ports   silver_maritime_areas
   │
   ├─ 25_port_dimension.sql             (normalize + stable-key upsert/delete)
   │     Gold  dim_port
   │
   └─ 26_maritime_area_dimension.sql    (normalize + stable-key upsert/delete)
         Gold  dim_maritime_area
```

Silver is internal staging — it is **not** published to the serving artifact,
only these ten Gold tables are.

---

## Data quality audit

`quality.py` runs the Phase 9 integrity audit over the finished star schema. It
is read-only, so it can target either the warehouse (when no writer holds it) or
the serving copy:

```bat
python quality.py --db data\maritime_serving.duckdb
python quality.py --db data\maritime_prod.duckdb --json report.json
```

The 30 checks cover:

- **Referential integrity** — `fact_port_calls.port_key -> dim_port`,
  `fact_position_reports.maritime_area_key -> dim_maritime_area`, the position
  port key, the daily `date_key -> dim_date`, and every fact's
  `mmsi -> dim_vessel`.
- **Uniqueness** — `dim_port.port_code`, `dim_maritime_area.source_area_id`,
  `fact_port_calls.port_call_key`, `dim_vessel.mmsi`, `dim_date.date_key` and
  the daily `(mmsi, date_key)` grain.
- **Temporal integrity** — `arrival < departure`,
  `previous_timestamp <= timestamp`, `elapsed_seconds >= 0`, and activity
  segments that end at or after they start.
- **Geographic integrity** — latitude/longitude ranges on positions, port
  calls, activity segments, ports, maritime-area centroids and AtoN.
- **Movement integrity** — impossible speeds and distances, zero-time jumps,
  flagged anomalies and flag consistency.

The result is `PASS`, `WARN` (only retained movement anomalies), `FAIL` (a
real integrity violation) or `SKIP` (the database has not been built yet).
`python transform.py --quality-report` runs the same audit after a transform.

## Analytical validation

`analytics.py` runs the Phase 10 validation: one read-only query per analytical
question from the specification, grouped into five sections:

```bat
python analytics.py --db data\maritime_serving.duckdb
python analytics.py --db data\maritime_prod.duckdb --json report.json
python analytics.py --section ports --section voyages --limit 20
```

| Section | Questions |
|---|---|
| `vessel_movement` | distance per vessel, most active, longest stationary, most AIS gaps |
| `maritime_traffic` | observations per area, unique vessels per area, traffic by day |
| `ports` | visits per port, vessels behind each call, dwell time, repeat visits |
| `voyages` | reported destinations, destination presence, hours between calls |
| `data_quality` | destination matches, area coverage, significant speed differences |

The overall status is `PASS` (every query ran), `PARTIAL` (some tables missing)
or `SKIP` (empty database). An `EMPTY` per-query result is valid — the short
Singapore snapshot has no AIS gaps, no repeat port visits and no two-call
vessels — and does not lower the status. `--limit` only controls how many rows
are printed; each query is fully evaluated so the true row count is reported.

## Known limitations

- **No `voyage_id` or `created_at` on `fact_position_reports`.** Voyage context
  is event-sourced in `fact_voyage_updates` and matched at port-call arrival
  with an ASOF predicate. Use the same join when per-position voyage context is
  needed.
- **Port detection uses one global radius and the nearest port wins.** A berth
  drift between nearby terminals is mitigated by merging contiguous runs within
  `AIS_PORT_AREA_RADIUS_NM`; a port change farther apart still starts a new
  call. Broad destination codes are resolved, and a same-country destination
  within `AIS_DESTINATION_MATCH_RADIUS_NM` matches the detected terminal.
  Terminal codes absent from the port reference remain `UNMATCHED`.
- **Derived history is rebuilt per affected vessel.** This is intentional for
  late-arrival correctness but scales with the vessel's history.
- **Out-of-order timestamps can shift neighbouring movement metrics** until the
  next rebuild. Ordering is deterministic by `(timestamp_utc, report_id)`.
- **`destination_match_status` is "as known at arrival".** A destination
  broadcast after arrival does not rewrite the call.
- **Port-reference invalidation is content-based.** The Phase 7/8 markers
  fingerprint the `dim_port` columns enrichment reads (code, name, country and
  coordinates), so a reload that changes ports without advancing
  `source_loaded_at` still re-enriches. A timestamp-only or zone-only change
  does not force a rebuild. See `docs/ENRICHMENT.md` §16.
- **Reference loading needs the warehouse write lock.** Stop the daemon before
  `python reference.py --load`.
- **Bronze retention is opt-in.** `maintenance.py --prune-bronze` deletes
  `raw_ais_stream` rows older than the retention window, clamped to the
  transform watermark so unprocessed rows are never removed. The default keeps
  everything, a prune is followed by `CHECKPOINT`, and pruned history cannot be
  rebuilt by `--full-refresh`. See `docs/ENRICHMENT.md` §17.
