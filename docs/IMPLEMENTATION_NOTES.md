# Implementation Notes — Real-Time Maritime AIS Pipeline

A record of everything built so far for the AIS data pipeline described in
`ais_pipeline_specification.md`.

**Project directory:** `test_suezpulse`
**Platform:** Windows 10/11, Python 3.10.11
**Status:** Bronze + Silver + Gold + Serving layer complete and verified end-to-end against the live aisstream.io feed — Class A **and** Class B vessels, dynamic voyage tracking, Aids to Navigation, derived vessel activity segments, port calls, daily vessel activity, a warehouse-wide quality audit, and a read-only analytical validation report. See section 16 for the message-type expansion, section 19 for Phase 6, section 20 for Phase 7, section 21 for Phase 8, section 22 for Phase 9 and section 23 for Phase 10.

---

## 1. Summary

The pipeline follows the Medallion architecture from the spec:

```
aisstream.io (WSS)
        │
        ▼
   ┌─────────┐   ingest.py      raw JSON envelopes, batched
   │ BRONZE  │   ──────────►    raw_ais_stream, dead_letter_queue
   └─────────┘
        │
        ▼
   ┌─────────┐   transform.py   typed parsing + validation
   │ SILVER  │   ──────────►    silver_position_reports, silver_class_b_positions,
   └─────────┘                  silver_ship_static,   silver_class_b_static,
        │                       silver_aids_to_navigation
        ▼
   ┌─────────┐   transform.py   star schema
   │  GOLD   │   ──────────►    dim_vessel,            dim_aid_to_navigation,
   └─────────┘                  fact_position_reports, fact_voyage_updates,
                                fact_vessel_activity
        │
        ▼
   ┌─────────┐   publish.py     copy Gold out of the locked warehouse
   │ SERVING │   ──────────►    data/maritime_serving.duckdb   (dashboards read this)
   └─────────┘
```

All four stages run inside **one** process (`ingest.py`), because DuckDB only
permits a single read-write process per database file. See
[section 7](#7-the-duckdb-concurrency-finding) — this was the single most
important discovery of the project and it changes the spec's Serving Layer
design.

Runtime output lives under `data/` (warehouse, serving copies, logs); code and
configuration stay in the project root, SQL in `sql/`, documentation in `docs/`.

---

## 2. Environment & Dependencies

**Interpreter:** Python 3.10.11

**Installed during this work:**
| Package | Version | Note |
|---|---|---|
| `duckdb` | 1.5.6 | installed by me (was missing) |

**Already present on the machine (reused):**
| Package | Version |
|---|---|
| `websockets` | 16.1.1 |
| `python-dotenv` | 1.1.1 |
| `pydantic` | 2.13.3 |
| `aiohttp` | 3.11.12 |
| `tenacity` | 9.1.4 |

`requirements.txt` pins only what the pipeline actually needs:

```
duckdb==1.5.6      # MERGE INTO (Gold load) requires 1.4+
websockets>=13.0
python-dotenv>=1.0
```

**API reference used:** <https://aisstream.io/documentation>
**Message model reference:** <https://github.com/aisstream/ais-message-models>

---

## 3. Files Created

| File | Size | Purpose |
|---|---:|---|
| `ingest.py` | ~33 KB | Bronze ingestion daemon + orchestration of the other stages |
| `transform.py` | ~9 KB | Silver/Gold transform runner (CLI + importable API) |
| `publish.py` | ~6 KB | Publishes Gold to a reader-safe serving artifact |
| `quality.py` | ~25 KB | Read-only Phase 9 warehouse data-quality audit + CLI |
| `analytics.py` | ~24 KB | Read-only Phase 10 analytical validation report + CLI |
| `maintenance.py` | ~17 KB | Opt-in Bronze retention, checkpoint and warehouse size report |
| `soak.py` | ~57 KB | Offline multi-day/multi-region soak + full-refresh comparison |
| `reset_data.py` | ~7 KB | Wipes all data for a clean restart (lock-aware) |
| `settings.py` | ~2 KB | Shared path defaults + logging setup |
| `sql/00_reset.sql` | ~1.2 KB | Destructive reset for `--full-refresh` |
| `sql/10_schema.sql` | ~14.5 KB | Silver + Gold DDL (idempotent, self-migrating) |
| `sql/20_silver_load.sql` | ~28.3 KB | Bronze → Silver parsing/validation (five streams) |
| `sql/30_gold_load.sql` | ~23.0 KB | Silver → Gold star schema build (six steps) |
| `tests/test_smoke.py` | ~6 KB | Offline schema/transform/publish smoke suite |
| `tests/test_soak.py` | ~14 KB | Offline Phase 6 soak-harness tests |
| `requirements.txt` | ~200 B | Python dependencies |
| `.env.example` | ~3.0 KB | Documented configuration template |
| `docs/STAR_SCHEMA.md` | ~8 KB | Reference for the Gold tables |
| `docs/SOAK_RUNBOOK.md` | ~15 KB | Offline soak guide and live multi-day/multi-region runbook |

*Sizes are approximate; `docs/` also holds the spec and this design record.*

**Files that were NOT created by me (pre-existing user work):**
- `docs/ais_pipeline_specification.md` — the source spec
- `docs/expand_message_types.txt` — the requirements note driving section 16
- `.env` — the user's real configuration (contains a live API key; git-ignored)
- `data/maritime_prod.duckdb` — the user's live warehouse
- `data/logs/` — created as a side effect of running the daemon

---

## 4. `ingest.py` — Bronze Layer Ingestion Daemon

An asyncio daemon that maintains a resilient WebSocket to aisstream.io and
bulk-appends raw JSON to DuckDB.

### 4.1 Connection (`AISStreamClient`)

| Setting | Value | Why |
|---|---|---|
| URL | `wss://stream.aisstream.io/v0/stream` | from spec / `AIS_STREAM_URL` |
| `compression` | `"deflate"` | spec requires permessage-deflate |
| `max_queue` | `AIS_QUEUE_MAXSIZE` | **bounded internal queue** — a stalled DB applies TCP back-pressure instead of growing memory without limit |
| `max_size` | `2**23` (8 MB) | generous headroom for AIS frames |
| `open_timeout` | `AIS_STREAM_OPEN_TIMEOUT_SECONDS` (default 60 s) | the aisstream upgrade can be slow; 10 s caused reconnect loops |
| `ping_interval` / `ping_timeout` | 20 s / 20 s | keepalive |
| `close_timeout` | 10 s | |

The subscription payload is sent **immediately** after the socket opens, so the
3-second contract is never at risk:

```python
payload = {"APIKey": ..., "BoundingBoxes": [...]}
if message_types: payload["FilterMessageTypes"] = [...]
if mmsi_filters:  payload["FiltersShipMMSI"] = [...]
```

On connect, the daemon logs whether `SubscriptionConfirmation.Message.CompressionEnabled`
is `true`, and **warns** if the stream came up uncompressed (uncompressed
connections become bandwidth-limited in September 2026).

### 4.2 Resilience

Infinite reconnect loop with **equal-jitter exponential backoff**:

```python
ceiling = min(60.0, 2.0 * 2 ** attempt)      # 2, 4, 8, ... capped at 60
delay   = random.uniform(ceiling / 2, ceiling)
```

- Base 2 s, ceiling 60 s — as specified.
- Jitter avoids synchronised retry storms while never sleeping less than
  `ceiling / 2`.
- The attempt counter **resets after a confirmed session**, so a long healthy
  run doesn't inherit a stale long delay on the next reconnect.
- The backoff sleep wakes early if shutdown is requested.

### 4.3 Batching Pipeline

```
WebSocket reader  ──put──►  asyncio.Queue(maxsize=20 000)  ──get──►  BatchWriter
   (producer)                                                          (consumer)
```

- Flush when **250 records** (`AIS_BATCH_SIZE`) **or** after a **5-second window**
  (`AIS_BATCH_WINDOW_SECONDS`) measured from the *first* record in the batch.
- The queue is bounded (20 000) to apply back-pressure rather than growing
  without limit.
- DuckDB calls are blocking, so every flush runs via `asyncio.to_thread` —
  the event loop keeps draining the socket while a write is in flight.

### 4.4 Storage Writes

- Single read-write connection owned by the daemon.
- Every flush is a **short-lived transaction**:
  ```sql
  BEGIN TRANSACTION;
  INSERT INTO raw_ais_stream ...;   -- executemany
  INSERT INTO dead_letter_queue ...;
  COMMIT;
  ```
  with `ROLLBACK` on any error.
- Failed flushes retry up to 3 times with `min(2.0 * attempt, 10.0)` backoff.
  Since a failed flush rolls back, retries cannot duplicate rows. After 3
  failures the batch is dropped and logged as an error.

### 4.5 Error Handling

- **Malformed JSON** → parsed in the producer; on failure the frame is recorded
  to `dead_letter_queue` with the exception text. The ingestion loop never
  stops.
- **Dropped connections** → logged with the exception type, then the backoff
  reconnect sequence runs.
- Any unexpected error is caught at the top of the stream loop.

### 4.6 Bronze Schema

```sql
CREATE TABLE IF NOT EXISTS raw_ais_stream (
    received_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    message_type VARCHAR,
    raw_json     JSON
);

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    received_at TIMESTAMP,
    error       VARCHAR,
    raw_payload VARCHAR
);
```

`received_at` is a naive UTC timestamp (`datetime.now(timezone.utc)` with tzinfo
stripped) because DuckDB `TIMESTAMP` is timezone-naive.

### 4.7 Shutdown

Handles `SIGINT`, `SIGTERM`, and `SIGBREAK`. On Windows the Proactor event loop
doesn't support `loop.add_signal_handler`, so the code falls back to
`signal.signal` + `loop.call_soon_threadsafe`.

Shutdown sequence:
1. `stop_event` set, socket task cancelled and awaited.
2. A `None` **sentinel** is pushed into the batch queue to wake the writer
   immediately (rather than waiting up to 5 s for the window to expire).
3. The writer drains and flushes everything.
4. The Gold publisher **task** is awaited, so an in-flight refresh finishes.
5. **Then** one final refresh + publish runs explicitly, via
   `GoldPublisher.refresh_once()`.
6. The DuckDB connection is closed.

Step 5 is deliberately ordered after step 3 so the serving artifact includes the
last flushed batch.

The publisher's own loop no longer refreshes on stop (it did originally). That
**raced the flush**: the task is woken by the same signal that begins the drain,
so it could run — and publish — while the last batch was still in memory. The
symptom was a serving copy (and Gold layer) missing the final few seconds of
traffic until the next run. Cancelling the cadence first and refreshing
explicitly afterwards removes the race.

### 4.8 CLI

```bat
python ingest.py --init-db      :: create the schema and exit (no API key needed)
python ingest.py                :: run the daemon
python ingest.py --log-level DEBUG
```

### 4.9 Logging & Observability

- Console + rotating file handler → `logs/ingest.log` (10 MB × 5 backups).
- Stats line every 60 s:
  `stats | persisted=… quarantined=… dropped=… queued=… queue_depth=…`
- Gold line every 60 s:
  `gold | refreshes=… publishes=…`

---

## 5. `transform.py` + `sql/` — Silver & Gold Layers

### 5.1 Incremental, Idempotent Design

A watermark table tracks how far Bronze has been consumed:

```sql
CREATE TABLE IF NOT EXISTS transform_state (
    pipeline         VARCHAR PRIMARY KEY,
    last_received_at TIMESTAMP,
    updated_at       TIMESTAMP
);
```

Each run:
1. `from_ts` = previous watermark (or epoch on first run / `--full-refresh`)
2. `to_ts` = `max(received_at)` in Bronze, **captured once at the start of the run**
3. Process the window `[from_ts, to_ts]`
4. Set the watermark to `to_ts`

Capturing `to_ts` up front is important: rows arriving *during* the transform
have `received_at > to_ts`, so they are picked up next run rather than being
silently skipped.

Because the window is **inclusive at both ends**, the boundary row is
reprocessed every run. That is intentional — the loads are idempotent, so
reprocessing is a no-op and no row can ever be missed.

**Idempotency keys:**
| Table | Key |
|---|---|
| `silver_position_reports` | `(received_at, md5(raw_json))` — identifies the Bronze row |
| `silver_ship_static` | `(received_at, md5(raw_json))` |
| `fact_position_reports` | `(mmsi, timestamp_utc, latitude, longitude)` — the AIS natural key |

Verified: `md5(raw_json::VARCHAR)` is stable because DuckDB stores the JSON text
verbatim (confirmed by comparing stored text to the inserted string).

### 5.2 Bronze → Silver (`20_silver_load.sql`)

Extracts fields with `raw_json->>'$.path'` and `TRY_CAST` (never `CAST`, so a
bad value yields `NULL` instead of aborting the load).

**Field mappings — `PositionReport`:**
| Silver column | Source |
|---|---|
| `mmsi` | `MetaData.MMSI`, falling back to `Message.PositionReport.UserID` |
| `ts_utc` | `MetaData.time_utc` (regex), falling back to `received_at` |
| `latitude` / `longitude` | `Message.PositionReport.Latitude` / `.Longitude` |
| `speed_over_ground` / `course_over_ground` | `.Sog` / `.Cog` |
| `true_heading` | `.TrueHeading` |
| `navigational_status_code` | `.NavigationalStatus` |
| `rate_of_turn` | `.RateOfTurn` |
| `position_accuracy` / `raim` | `.PositionAccuracy` / `.Raim` |
| `message_id` | `.MessageID` |
| `ship_name` | `MetaData.ShipName` (NULLIF empty) |

**Field mappings — `ShipStaticData`:**
| Silver column | Source |
|---|---|
| `mmsi` | `MetaData.MMSI` or `Message.ShipStaticData.UserID` |
| `imo` | `.ImoNumber` (NULLIF 0) |
| `vessel_name` / `call_sign` | `.Name` / `.CallSign` |
| `vessel_type_code` | `.Type` |
| `dimension_a..d` | `.Dimension.A` … `.Dimension.D` |
| `draught_meters` | `.MaximumStaticDraught` |
| `destination` | `.Destination` |

**Timestamp parsing.** Real aisstream payloads use Go's `time.String()` layout:

```
"2024-05-20 09:21:31.781972101 +0000 UTC"
```

This is not directly castable, so the SQL extracts the leading second-precision
stamp and only then casts:

```sql
TRY_CAST(
    regexp_extract(MetaData.time_utc,
                   '^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', 0)
    AS TIMESTAMP
)
```

Anything unparseable falls back to `received_at`. Verified against live data:
parsed timestamps land within ~1 s of receipt.

**Validation / filtering:**
- `mmsi` must be non-null.
- `latitude` must be in `[-90, 90]` and `longitude` in `[-180, 180]`.

This drops the AIS **sentinel values** (`91.0` latitude / `181.0` longitude both
mean "not available"), so the fact table only ever holds usable coordinates.

Beyond coordinates, the AIS *field-level* sentinels are also nulled rather than
stored as real numbers (`Sog >= 102.2`, `Cog >= 360.0`, `TrueHeading` outside
`0-359`, `RateOfTurn = -128`, `Draught = 0`). On the first live sample that
silenced 12 headings, 3 courses and 1 speed that would otherwise have looked
like real measurements. `NavigationalStatus = 15` is deliberately *kept* — it is
a meaningful category ("undefined"), not a sentinel.

Silver also covers four more streams; see section 16.

### 5.3 Gold Schema

The two core tables below match the spec. The expansion added a further
dimension (`dim_aid_to_navigation`), a further fact table
(`fact_voyage_updates`) and a handful of columns — section 16 has the current,
complete picture.

```sql
CREATE TABLE IF NOT EXISTS dim_vessel (
    mmsi             VARCHAR PRIMARY KEY,
    imo              INTEGER,
    vessel_name      VARCHAR,
    call_sign        VARCHAR,
    vessel_type_code INTEGER,
    length_meters    FLOAT,
    width_meters     FLOAT,
    updated_at       TIMESTAMP,
    -- added by the expansion: the vessel's LATEST known voyage values ...
    destination      VARCHAR,
    eta_resolved_at  TIMESTAMP,
    draught_meters   FLOAT,
    voyage_updated_at TIMESTAMP
    -- ... with the full change history in fact_voyage_updates
);

CREATE TABLE IF NOT EXISTS fact_position_reports (
    report_id                BIGINT,
    mmsi                     VARCHAR,
    timestamp_utc            TIMESTAMP,
    latitude                 DOUBLE,
    longitude                DOUBLE,
    speed_over_ground        FLOAT,
    course_over_ground       FLOAT,
    true_heading             INTEGER,
    navigational_status_code INTEGER,
    -- added by the expansion: which transponder sent it, and as what
    transponder_class        VARCHAR,   -- 'A' (types 1/2/3) | 'B' (types 18/19)
    position_source          VARCHAR,   -- the exact AIS message type
    FOREIGN KEY (mmsi) REFERENCES dim_vessel(mmsi)
);
```

`report_id` is generated from `seq_fact_position_reports`.

### 5.4 Silver → Gold (`30_gold_load.sql`)

Runs in **six ordered steps**:

1. `dim_vessel` upsert (SCD Type 1)
2. stub dimension rows for position-only MMSIs
3. `fact_position_reports` insert
4. `fact_voyage_updates` change log
5. `dim_vessel` voyage columns
6. `dim_aid_to_navigation` upsert

Steps 1-3 build the vessel star schema and are detailed below; steps 4-6 add
voyage tracking and the AtoN dimension (section 16).

**Step 1 — `dim_vessel` upsert (SCD Type 1).**
Resolves the newest **non-null** value of each field per MMSI and `MERGE`s it in.
Older reports never overwrite newer ones:

```sql
WHEN MATCHED AND (t.updated_at IS NULL OR s.updated_at >= t.updated_at)
THEN UPDATE SET ...
```

`UPDATE` uses `COALESCE(new, existing)` so a partial static report (common — AIS
sends type-5 messages in fragments) doesn't erase previously known fields.

Derived dimensions:
- `length_meters = dimension_a + dimension_b`
- `width_meters = dimension_c + dimension_d`
- both wrapped in `NULLIF(..., 0)` — AIS reports `0,0` when dimensions are unknown

**Step 2 — stub dimension rows.**
Vessels that have only ever sent position reports get a `dim_vessel` row with
the name taken from position `MetaData.ShipName`:

```sql
COALESCE(arg_max(p.ship_name, p.received_at), MAX(p.ship_name))
```

`updated_at` is set to the latest position time, so a real static report
arriving later always replaces the stub.

This exists because DuckDB 1.5 **enforces** the foreign key (see
[section 9.1](#91-duckdb-15-enforces-foreign-keys)). Without stubs, a vessel's
position facts could not be inserted at all, and dashboards could not join a
large share of the fact table to the dimension.

**Step 3 — `fact_position_reports` insert.**
Two independent duplication guards:

```sql
-- across runs: the anti-join cannot see rows from the same statement
AND NOT EXISTS (SELECT 1 FROM fact_position_reports f WHERE ...)

-- within a batch
ROW_NUMBER() OVER (PARTITION BY mmsi, ts_utc, latitude, longitude
                   ORDER BY received_at, payload_hash) AS rn
... WHERE rn = 1
```

This matters because AIS receivers relay the same report multiple times.

**Ordering is mandatory:** static upsert → stubs → facts. The foreign keys mean
every vessel must exist in `dim_vessel` before its position **or voyage** rows
are written. Step 6 is self-contained and needs only Silver.

### 5.5 Transactionality

The whole run — reset (if any), schema, silent load, Gold load, and the
watermark update — executes inside **one transaction**. A failure anywhere
rolls everything back, so the watermark never advances past data that wasn't
fully loaded, and the Gold layer is never left half-built.

### 5.6 CLI

```bat
python transform.py                          :: incremental load
python transform.py --publish                :: incremental load + serving artifact
python transform.py --full-refresh           :: drop Silver/Gold and rebuild everything
python transform.py --serving-mode parquet   :: publish as Parquet instead
python transform.py --serving-mode both      :: publish both artifacts
```

Exit codes: `0` success, `2` database missing, `3` database locked by another
process (with an explanatory message).

### 5.7 Resetting all data (`reset_data.py`)

`--full-refresh` rebuilds the derived layers but always keeps the Bronze
archive. To go all the way back to nothing, `reset_data.py` deletes the
warehouse, both serving artifacts and the log directory:

```bat
python reset_data.py             :: show the plan, then confirm
python reset_data.py --dry-run   :: show the plan, delete nothing
python reset_data.py --yes       :: unattended
```

Every path comes from the same `.env` the pipeline reads, so a mode you don't
use simply has nothing to delete, and leftovers from a previous
`AIS_SERVING_MODE` are cleaned up too.

It refuses to run while the warehouse is still open (exit code `3`). That guard
is load-bearing on Windows: DuckDB opens its file with `FILE_SHARE_DELETE`, so a
plain `Remove-Item` **succeeds** even while the daemon is writing — it deletes
the database out from under a live process with no error at all, and the daemon
keeps writing into the orphaned file. `reset_data.py` probes the file read-only
first (the one-reader-or-one-writer rule makes that fail while a writer is
attached) and stops instead.

---

## 6. `publish.py` — Serving Layer

### 6.1 Why it exists

DuckDB allows **one read-write process OR many read-only processes** on a
database file — never both. While `ingest.py` holds `data/maritime_prod.duckdb`
open, no other process can open it, **including with `read_only=True`**. So
dashboards cannot read the warehouse directly.

`publish.py` copies the Gold tables into a **separate artifact that has no
writer**, which any number of readers can open concurrently.

### 6.2 Modes

| Mode | Output | Notes |
|---|---|---|
| `duckdb` | `data/maritime_serving.duckdb` | single file, atomic swap |
| `parquet` | `data/serving/<table>.parquet` | no DB handle at all; suits Pandas/Jupyter |
| `both` | both of the above | one refresh feeds two consumers; the DuckDB swap happens first |
| `none` | — | publishing disabled |

`duckdb` is the built-in default; the shipped `.env` uses **`both`** so the file
and the Parquet folder are always in step. In `both` mode the database is
written first — it is the atomic single-file swap, so a reader that only waits
on that artifact never sees a half-written schema while the Parquet files are
still being produced. A no-change cycle is skipped only when **both** artifacts
are already on disk, so a publish that failed halfway is completed on the next
cycle.

Published tables: `dim_vessel`, `dim_port`, `dim_maritime_area`, `dim_date`,
`dim_aid_to_navigation`, `fact_position_reports`, `fact_voyage_updates`,
`fact_vessel_activity`, `fact_port_calls` and `fact_daily_vessel_activity` —
the whole ten-table Gold star schema.
The list lives in `publish.SERVING_TABLES`. Silver is deliberately **not**
published: it is internal staging, and shipping it would only widen the artifact
without helping a dashboard.

### 6.3 Atomic publish (duckdb mode)

```
1. ATTACH '<target>.tmp' AS serving
2. CREATE OR REPLACE TABLE serving.<t> AS SELECT * FROM <t>   (per table)
3. DETACH serving
4. verify no `<target>.tmp.wal` survived   ← refuse to publish if one did
5. os.replace(<target>.tmp, <target>)      ← with retries
```

Step 4 guards against the `os.replace` orphaning a write-ahead log, which would
corrupt the served copy. Step 5 retries on transient Windows file locks.

Verified: `os.replace` **succeeds even while a reader holds the target open**,
so readers always observe a complete database and never a half-written one.

### 6.4 Parquet mode

```sql
COPY (SELECT * FROM <table>) TO '<target>.tmp' (FORMAT PARQUET)
```

then `os.replace` per table.

---

## 7. The DuckDB Concurrency Finding

**This is the most consequential discovery of the project.**

### 7.1 Evidence

I probed DuckDB's cross-process locking directly. With one process holding a
read-write connection:

| Attempted access | Result |
|---|---|
| Second **read-write** connection, other process | `IOException: Cannot open file ... being used by another process` |
| **Read-only** connection, other process | **Fails identically** |
| Read-only under a read-only connection | works (not tested across processes) |

Confirmed against the DuckDB documentation:

> **Read-write mode:** one process can both read and write to the database.
> **Read-only mode:** multiple processes can read from the database, but no
> processes can write.

### 7.2 Consequence

The spec's Serving Layer says:

> Dashboards and analytical queries must connect using read-only mode
> (`duckdb.connect('data/maritime_prod.duckdb', read_only=True)`) to prevent
> file-locking contention.

**This does not work.** While the 24/7 daemon runs, `read_only=True` fails too.
Nothing — not the transform, not Streamlit, not Grafana — can open the
warehouse.

### 7.3 Solution chosen

Per user decision: **the daemon runs the transform and publishes a serving copy.**

- `ingest.py` opens a **second connection to the same file** for the transform.
  This is legal because the exclusive lock guards *processes*, not connections
  within one process. Verified: two read-write connections in one process can
  run overlapping transactions on different tables (appends never conflict
  under DuckDB's MVCC).
- After each refresh, Gold is published to `data/maritime_serving.duckdb`.
- Dashboards open the serving file read-only — no coordination with the daemon
  required.

### 7.4 Additional constraint discovered

Within a **single process** you also cannot mix read-only and read-write
connections to the same file:

```
ConnectionException: Can't open a connection to same database file
with a different configuration than existing connections
```

This affects tests and any future in-process dashboard, not the runtime design.

---

## 8. Daemon Orchestration (Gold refresh inside `ingest.py`)

The `GoldPublisher` class runs a background task alongside ingestion:

```python
await self._cycle()               # startup catch-up (immediate)
while True:
    await wait_for(stop_event, timeout=AIS_TRANSFORM_INTERVAL_SECONDS)
    if stop_event.is_set():
        return                    # shutdown refresh is driven by the caller
    await self._cycle()           # to_thread -> transform + publish
```

Each cycle, on its own DuckDB connection:
1. `transform.run_transform(connection)`
2. If any table changed **or** the serving artifact is missing → `publish.publish(...)`

Failures are logged and retried on the next interval — they never kill the
ingestion loop. The watermark guarantees a retry re-processes the same data
rather than skipping it.

Because the publish is skipped when nothing changed, a quiet network doesn't
cause pointless file churn.

**The first cycle is a startup catch-up.** It runs immediately, before the
first interval wait. If a previous process wrote Bronze rows but was killed
before its final refresh, the serving artifact is repaired on restart instead
of staying stale for a full interval.

**Each cycle is timed.** `last_cycle_seconds`, `max_cycle_seconds` and
`cycle_overruns` are exposed to the stats reporter, and a cycle longer than
`AIS_TRANSFORM_INTERVAL_SECONDS` logs a warning. Cycles never overlap: they run
sequentially on the publisher task, and `_cycle_lock` also serialises the
shutdown refresh against any in-flight cycle.

**A task watchdog guards the daemon.** `amain()` watches the batch writer, the
stream client and the publisher. If one ends unexpectedly (exception, clean
early exit or cancellation), the watchdog logs it and sets the same stop event
as SIGINT/SIGTERM, so the normal drain and final publish still run. The stats
reporter is observability only and is deliberately not watched.

**The final refresh is not run from this loop.** `amain()` awaits the task (so
any in-flight cycle completes) and then calls `GoldPublisher.refresh_once()`
once, *after* the writer has drained. Refreshing from the loop raced that drain
— see [4.7](#47-shutdown).

---

## 9. Bugs Found and Fixed While Building

These are worth recording because they were non-obvious.

### 9.1 DuckDB 1.5 enforces foreign keys

**Assumption:** DuckDB parses `FOREIGN KEY` but doesn't enforce it (true in older
versions).

**Reality:**
```
ConstraintException: Violates foreign key constraint because
key "mmsi: 255805678" does not exist in the referenced table
```

**Fix:** reorder `30_gold_load.sql` so `dim_vessel` static upsert **and** stub
rows are both written **before** `fact_position_reports`. This is the correct
order anyway, and it means the star schema is genuinely referentially intact.

### 9.2 Within-batch duplicates

**Symptom:** a duplicate AIS report (same vessel, second, and coordinates)
produced two fact rows.

**Cause:** the `NOT EXISTS` anti-join only sees rows that were in the table
*before* the statement began — it cannot see rows inserted by the very same
`INSERT`. Reproducing the test also re-processed the watermark boundary.

**Fix:** added a `ROW_NUMBER() OVER (PARTITION BY <natural key>)` ranking with
`WHERE rn = 1`, alongside the existing anti-join.

### 9.3 (Test-only) read-only/read-write mix in one process

Covered in [7.4](#74-additional-constraint-discovered). Adjusted the test
harness to reuse the live connection for expected counts.

---

## 10. Configuration Reference

All settings come from environment variables. A `.env` file is auto-loaded
(without overriding variables already set in the environment).

| Variable | Default | Purpose |
|---|---|---|
| `AISSTREAM_API_KEY` | *(required)* | aisstream.io API key |
| `AIS_STREAM_URL` | `wss://stream.aisstream.io/v0/stream` | stream endpoint |
| `AIS_STREAM_OPEN_TIMEOUT_SECONDS` | `60` | WebSocket upgrade timeout |
| `AIS_DB_PATH` | `data/maritime_prod.duckdb` | warehouse file |
| `AIS_LOG_DIR` | `data/logs` | log directory |
| `AIS_LOG_LEVEL` | `INFO` | log level |
| `AIS_BATCH_SIZE` | `250` | flush threshold (records) |
| `AIS_BATCH_WINDOW_SECONDS` | `5` | flush threshold (seconds) |
| `AIS_QUEUE_MAXSIZE` | `20000` | producer/consumer queue bound |
| `AIS_DB_MAX_RETRIES` | `3` | flush retry attempts |
| `AIS_MESSAGE_TYPES` | 6 types (see section 16) | subscription filter |
| `AIS_MMSI_FILTERS` | *(empty)* | optional MMSI allow-list (max 200) |
| `AIS_BOUNDING_BOXES` | *(see note)* | JSON `[[[lat,lon],[lat,lon]],…]` |
| `AIS_TRANSFORM_ENABLED` | `true` | run Gold refresh inside the daemon |
| `AIS_TRANSFORM_INTERVAL_SECONDS` | `60` | Gold refresh cadence |
| `AIS_SERVING_MODE` | `both` | `duckdb` \| `parquet` \| `both` \| `none` |
| `AIS_SERVING_DB` | `data/maritime_serving.duckdb` | serving DB path |
| `AIS_SERVING_PARQUET_DIR` | `data/serving` | serving Parquet directory |
| `AIS_GAP_THRESHOLD_MINUTES` | `30.0` | movement signal-gap threshold (Phase 4) |
| `AIS_MAX_PLAUSIBLE_SPEED_KNOTS` | `60.0` | movement invalid-speed ceiling (Phase 4) |
| `AIS_ACTIVITY_STATIONARY_MAX_KNOTS` | `0.5` | activity `STATIONARY` upper bound (Phase 6) |
| `AIS_ACTIVITY_SLOW_MAX_KNOTS` | `3.0` | activity `SLOW_MOVEMENT` upper bound (Phase 6) |
| `AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS` | `15.0` | activity `MOVING` upper bound (Phase 6) |
| `AIS_PORT_DETECTION_RADIUS_NM` | `3.0` | port detection radius in nautical miles (Phase 7) |
| `AIS_MIN_PORT_DWELL_MINUTES` | `10.0` | minimum observed dwell for a port call (Phase 7) |
| `AIS_PORT_AREA_RADIUS_NM` | `5.0` | merge contiguous port runs within one area (Phase 2) |
| `AIS_DESTINATION_MATCH_RADIUS_NM` | `15.0` | same-country destination match radius; `0` disables (Phase 2) |
| `AIS_DATE_DIM_START` | `2000-01-01` | first day of the generated `dim_date` range (Phase 8) |
| `AIS_DATE_DIM_END` | `2100-12-31` | last day of the generated `dim_date` range (Phase 8) |

> **Note on `AIS_BOUNDING_BOXES`:** the code default and the user's `.env` both
> point at the **Strait of Malacca / Singapore Strait** —
> `[[[1.15, 103.50], [1.45, 104.15]]]`. The global default
> `[[[-90,-180],[90,180]]]` is available as a commented line in `.env.example`.

> **Note:** the user's `.env` now carries the full key set, including
> `AIS_TRANSFORM_*`, `AIS_SERVING_*` and the six-type `AIS_MESSAGE_TYPES`. It is
> set to `AIS_SERVING_MODE=both`, so each refresh publishes both the DuckDB
> serving file and the Parquet folder.

> **Phase 9 audit:** `python quality.py --db <file>` runs the read-only
> warehouse audit. `python transform.py --quality-report` runs it after a
> transform. It is a CLI, not an environment setting; `--max-plausible-speed-knots`
> overrides the movement ceiling when it differs from
> `AIS_MAX_PLAUSIBLE_SPEED_KNOTS`.

---

## 11. How To Run

```bat
:: 1. dependencies
python -m pip install -r requirements.txt

:: 2. configuration
copy .env.example .env
:: then edit .env and set AISSTREAM_API_KEY

:: 3. create the database schema (no API key required)
python ingest.py --init-db

:: 4. start the 24/7 pipeline (ingest + Gold refresh + serving publish)
python ingest.py

:: 5. dashboards read THIS file, never the warehouse
::    duckdb.connect("data/maritime_serving.duckdb", read_only=True)
```

Standalone / maintenance use:

```bat
:: transform only (requires the daemon to be STOPPED - it takes the write lock)
python transform.py --publish

:: rebuild Gold from all Bronze
python transform.py --full-refresh --publish

:: warehouse size report (read-only) and opt-in Bronze retention
python maintenance.py
python maintenance.py --prune-bronze --dry-run
python maintenance.py --prune-bronze --days 30 --yes
python maintenance.py --checkpoint

:: offline multi-day/multi-region soak (temp database, no daemon, no API key)
python soak.py
python soak.py --days 7 --vessels-per-region 3 --report soak_report.json
```

Example dashboard query against the serving copy:

```python
import duckdb
con = duckdb.connect("data/maritime_serving.duckdb", read_only=True)
con.execute("""
    SELECT d.vessel_name, f.timestamp_utc, f.latitude, f.longitude, f.speed_over_ground
    FROM fact_position_reports f
    JOIN dim_vessel d USING (mmsi)
    ORDER BY f.timestamp_utc DESC
    LIMIT 20
""").df()
```

---

## 12. Verification Performed

### 12.1 `ingest.py` self-tests (offline)

| Test | Result |
|---|---|
| Bounding-box parsing + validation (incl. malformed input) | pass |
| Backoff bounds (0 < delay ≤ 60, first ≤ 2 s) | pass |
| Subscription payload shape | pass |
| Schema creation + JSON round-trip | pass |
| Batch pipeline (250/5 s path, malformed quarantine) | pass |
| Flush retry with a failing writer | pass |

### 12.2 `transform.py` tests (6 passes)

1. First incremental run — correct silver/gold counts, derived dimensions, stub names
2. Idempotency — re-run with no new data produces zero deltas
3. New data — stub upgraded to real static data; within-batch duplicate collapsed
4. Another no-op run
5. `--full-refresh` — full rebuild produces identical results
6. Empty Bronze database — schema created, `status = no_bronze`

Also asserted: `report_id` uniqueness, zero orphan facts, and that
`timestamp_utc` comes from `MetaData.time_utc` rather than `received_at`.

### 12.3 Integration tests (daemon + concurrent publish)

| Phase | Result |
|---|---|
| Ingest while Gold refresh runs concurrently | 16/16 frames persisted, 0 errors |
| Serving file produced, no stray `.tmp` / `.wal` | pass |
| **Cross-process read of the warehouse while locked** | `FAIL IOException` (expected) |
| **Cross-process read of the serving copy while warehouse locked** | `OK 16` |
| Serving contents match the warehouse | pass |
| Serving star schema joins | 16/16 |
| Parquet mode | pass |
| Both mode (database + Parquet from one refresh) | pass — same row counts in both |
| Shutdown-time final refresh reflects latest data | pass |

### 12.4 Live end-to-end run (real stream, 45 s, temp database)

```
DuckDB ready at ...\live_e2e\live.duckdb
AIS ingestion daemon started (batch=50 records / 2.0s window)
Gold refresh every 10s (serving mode: duckdb)
Connecting to wss://stream.aisstream.io/v0/stream
Subscription sent: 1 bounding box(es), message types=PositionReport,ShipStaticData
Subscription confirmed (permessage-deflate negotiated)
Processing Bronze window [1970-01-01 00:00:00 .. 2026-10-16 01:53:50.334465]
Gold refresh: silver_position_reports  +3  (total 3)
Gold refresh: dim_vessel               +3  (total 3)
Gold refresh: fact_position_reports    +3  (total 3)
Published serving database -> ...\live_serving.duckdb
... (repeats every 10 s) ...
Shutdown requested; draining buffers
Gold refresh: fact_position_reports    +1  (total 26)     <- final flush captured
Published serving database -> ...\live_serving.duckdb
Stopped | persisted=28 quarantined=0 dropped=0
```

Final counts: 28 raw, 0 dead-letter, 26 silver positions, 1 silver static,
26 dims, 26 facts. Serving copy matched. Real vessels resolved, e.g.
`BYD JINAN`, `MPA 5`, `GOLDEN ANTARES`, `SEA LONGEVITY`, `SAFESEA VARUNA` —
all in the Singapore Strait.

> This transcript predates section 16. The subscription line above shows the
> original two types; the current default requests six, and a later live run is
> summarised in section 16.7.

### 12.5 Transform against the user's real data (on a copy)

29 position reports + 4 static reports → 29 silver positions, 4 silver static,
32 dims (4 with full details, 28 stubs), 29 facts, all joined. Sample:
`REBECCA SCHULTE` / IMO 9576753 / 177 × 27 m, `EAGLE M` / IMO 9334284 / 285 × 43 m.

---

## 13. Deviations From the Specification

| # | Spec says | We do | Why |
|---|---|---|---|
| 1 | Dashboards read `data/maritime_prod.duckdb` read-only | Dashboards read `data/maritime_serving.duckdb` read-only | The spec's approach is impossible while the daemon runs ([section 7](#7-the-duckdb-concurrency-finding)) |
| 2 | Transform is a scheduled/event-driven SQL script | Runs inside the daemon on a timer, also available as a standalone CLI | Only workable option given the lock model |
| 3 | Subscription unspecified beyond bbox | Defaults to the six vessel-relevant types (section 16) | Covers Class A and Class B positions, both static forms and AtoN; `dim_vessel` needs name/IMO/type/dimensions, which only the static messages provide |
| 4 | — | Stub `dim_vessel` rows for position-only MMSIs | DuckDB enforces the FK; without stubs those facts can't be inserted and can't be joined |
| 5 | Gold schema only | Added a Silver layer (five tables) | The spec names a Silver layer but never defines it; separating parse-validate from star-schema build keeps both simple |
| 6 | `dead_letter_queue` shape unspecified | `(received_at, error, raw_payload)` | |
| 7 | `report_id BIGINT` | Sequence-generated (`seq_fact_position_reports`) | |
| 8 | Global bounding box | Default and `.env` both use the Malacca/Singapore Strait | User change — kept as-is |
| 9 | Gold schema has two tables | Added `dim_aid_to_navigation` and `fact_voyage_updates` | AtoN are navigational marks, not vessels, so they get their own dimension; voyage changes need history, not just the latest value |
| 10 | — | `transponder_class` + `position_source` on `fact_position_reports` | Keeps Class A and Class B in one fact table while remaining able to tell them apart |
| 11 | — | `MetaData` auxiliary fields preserved on every Silver table | Requested for advanced analytics; the envelope's own lat/lon and timestamp are stored beside the message's, which genuinely differ |
| 12 | — | `fact_voyage_updates` is append-only and only on real change | A type-5 broadcast every few minutes would otherwise bury the handful of changes that matter |
| 13 | Movement metrics calculated for new facts | Recompute every fact of an affected MMSI, with a one-time legacy backfill | A late-arriving report changes the predecessor of the row that follows it; recomputing the chain keeps the metrics correct without a full-table scan on every run |
| 14 | — | `fact_position_reports.maritime_area_key` is a logical reference, not a database FK | DuckDB cannot add a FK with `ALTER TABLE`; declaring it only in `CREATE` would make fresh and upgraded databases diverge. The Phase 5 quality check enforces referential integrity instead. |
| 15 | — | Activity segmentation uses reported `speed_over_ground`, treats a signal gap as its own `SIGNAL_GAP` segment, and rebuilds every segment of an affected vessel | The reported speed is the direct AIS measurement; a gap means the activity during the silence is unknown, so no segment spans it; a late report can move any boundary, so a tail-only append is unsafe. |
| 16 | Port calls from a configurable radius + dwell | Added `is_open` and `destination_match_status`; departure is the last in-radius observation, not an interpolated crossing; `port_key` is a logical reference | A snapshot can end mid-visit, so an explicit open flag is needed; inventing a crossing would fabricate evidence; the reference dimension can drop a port, and DuckDB cannot add a FK with `ALTER TABLE`. |
| 17 | Daily aggregation at vessel + date grain, with a date dimension | Generated `dim_date` locally for a configurable range; `date_key` is `YYYYMMDD`; daily distance excludes the cross-midnight leg; activity/gap minutes are prorated across midnight; `date_key` is a logical reference, not a FK | A calendar is deterministic and needs no download; excluding the cross-midnight leg keeps distance and position count over the same interval; prorating attributes time to the day it actually elapsed; DuckDB cannot add a FK with `ALTER TABLE`, and the calendar is regenerated when its range changes. |
| 18 | `fact_position_reports` conceptually includes `voyage_id` | Voyage context lives in `fact_voyage_updates`; port calls use an ASOF match on `reported_at <= arrival_timestamp`. `fact_position_reports` has no `voyage_id`. | Per-position voyage attribution would duplicate the event log and require re-attribution when late voyage updates arrive. The event log plus an ASOF match at the event that needs it (arrival) is simpler and remains correct. Analysts can join `fact_voyage_updates` with an ASOF predicate when per-position context is needed. |
| 19 | `fact_position_reports` conceptually includes `created_at` | Not carried on the fact; ingestion time is preserved in Bronze/Silver as `received_at`. | The fact is keyed by the AIS `timestamp_utc`; a per-row ETL timestamp is not used by any phase and would add storage for no analytical benefit. |

---

## 14. Known Notes / Gotchas

- **Never open `data/maritime_prod.duckdb` while the daemon runs** — even read-only.
  Use the serving copy.
- **`transform.py` standalone requires the daemon to be stopped.** It fails
  fast with exit code `3` and an explanatory message rather than hanging.
- **`SubscriptionConfirmation` envelopes are logged, not stored in Bronze.**
  They are control messages, not telemetry; keeping them out of the landing
  table avoids one row per reconnect. The log still records each confirmation.
- **`speed_over_ground` shows `FLOAT` artefacts** (e.g. `0.10000000149011612`)
  because the spec types it as `FLOAT`. It can be rounded at query time.
- **Bronze retention is opt-in.** `maintenance.py` reports file/WAL/block size
  and, with `--prune-bronze`, deletes `raw_ais_stream` rows older than `--days`
  (default 30). It keeps everything by default, never deletes a row at or after
  the transform watermark, and refuses when Bronze has rows but no watermark.
  See section 25 and
  [`ENRICHMENT.md` §17](ENRICHMENT.md#17-hardening-phase-5--retention-and-maintenance).
- **`received_at` and `transform_state.updated_at` are UTC.** Machine local time
  here is UTC+3 (UTC+2 in winter), so log timestamps and data timestamps differ;
  this is correct, not a bug.
- **NSSM:** configure the service to send CTRL_BREAK (or set a stop timeout) so
  the graceful shutdown path runs; otherwise the final flush/publish is skipped.
  Allow at least 300 s for the drain and final refresh. A force kill still
  cannot run the final publish, but the Phase 3 task watchdog turns an
  unexpected task death into the graceful path, and the startup catch-up
  publishes anything left behind on the next start.
- **The first Phase 4 run rebuilds port calls once.** The Phase 7/8 markers now
  fingerprint `dim_port` content instead of `max(source_loaded_at)`, so the
  first run after upgrading sees a changed signature and re-enriches all
  position facts, port calls and daily rows once. Later runs are incremental.
  See section 24 row 5 and
  [`ENRICHMENT.md` §16](ENRICHMENT.md#16-hardening-phase-4--reference-freshness).
- **The maritime-area RTREE is rebuilt after a bulk reload.**
  `reference.py --load` drops and recreates `idx_silver_maritime_areas_geom`
  inside the load transaction when the shapefile changes; a skipped reload
  leaves it alone.
- **Incremental and full-refresh now agree exactly.** An incremental build only
  reflects Bronze up to the watermark, so immediately after a daemon stops the
  last few seconds may still be pending. One more `python transform.py
  --publish` consumes them, after which the incremental result matches a
  `--full-refresh` table for table (verified on 7,788 real messages). The
  shutdown ordering fix in 4.7 removes this in normal operation.
- **aisstream does not relay every message type.** Across ~30,000 live messages
  it only ever sent the five vessel types plus `SubscriptionConfirmation`.
  Aids to Navigation (type 21) never arrived, even when subscribed to
  explicitly (section 16.6).
- **AIS ETA carries no year.** `eta_resolved_at` is inferred at load time: the
  same year is used unless that would place it more than 183 days in the past,
  in which case it rolls forward one year.
- **Class B type-18 reports carry no name.** The vessel name comes from
  `MetaData.ShipName`, which aisstream supplies on every message and which
  matched the vessel's own broadcast name in 1,008/1,008 real samples.
- **Fact keys are run-scoped, not permanent.** `report_id`, `voyage_id`,
  `activity_id` and `port_call_key` are sequence-generated. `activity_id` and
  `port_call_key` are reassigned whenever that vessel's derived history is
  rebuilt, and `--full-refresh` reassigns every fact key. Do not store them
  across runs. For persistent references use the natural keys:
  `(mmsi, port_key, arrival_timestamp)` for a port call and
  `(mmsi, activity_start_timestamp, activity_state)` for an activity segment.
- **Whole-vessel rebuilds are deliberate.** A late observation can move a
  segment or call boundary, or change a day's proration, so the affected
  MMSI's derived history is rebuilt. This is correct but scales with the
  vessel's history; section 24 records the hardening plan.
- **Timestamps are ordered by `(timestamp_utc, report_id)`.** A delayed or
  out-of-order frame can change the derived movement of its neighbours until
  the next rebuild; the whole-vessel rebuild repairs it. Missing or
  unparseable AIS timestamps fall back to `received_at`.
- **Voyage matching is "as known at arrival".** `destination_match_status`
  compares the latest `fact_voyage_updates` row with
  `reported_at <= arrival_timestamp`. A destination broadcast after arrival
  does not rewrite the call.
- **Port-reference invalidation is content-based.** The Phase 7 and Phase 8
  markers fingerprint the `dim_port` columns enrichment reads (code, name,
  country and coordinates), not `max(source_loaded_at)`. A reload that changes
  ports without advancing the timestamp still re-enriches; a timestamp-only or
  zone-only change does not force a rebuild. See section 24 row 5 and
  [`ENRICHMENT.md` §16](ENRICHMENT.md#16-hardening-phase-4--reference-freshness).
- **CRS and RTREE.** `silver_maritime_areas` is EPSG:4326 and carries an RTREE
  index; `dim_maritime_area` stores no geometry. `reference.py --load` rebuilds
  the index after a bulk area reload, inside the same transaction.
- **Reference loading needs the warehouse write lock.** Stop `ingest.py`
  before `python reference.py --load`; the same applies to a standalone
  `transform.py` run.

---

## 15. Possible Next Steps

- **Streamlit dashboard** reading `data/maritime_serving.duckdb` (the original
  "Serving Layer" goal). The serving copy now carries the full star schema, so
  vessel maps *and* voyage timelines can be built from it.
- **NSSM service setup** — wrap `python ingest.py`, tune stop handling so the
  flush-on-shutdown path always runs.
- **Indexes** — DuckDB zone maps handle analytical scans well; an ART index on
  `fact_position_reports(mmsi)` could help selective lookups if needed.
- **Alerting** — expose `dead_letter_queue` depth and ingest lag.
- **AtoN** — no work needed unless aisstream starts relaying type 21; the
  pipeline already parses and loads it (section 16.6).

*Completed since the first draft of this list: the subscription expansion and
Class B support (section 16), the `ais_pipeline_specification.md` Serving
Layer correction, and the opt-in Bronze retention/maintenance CLI (section 25).*

The remaining operational items are sequenced in section 24 (Known Limitations
and Production Hardening).

---

## 16. Message-type Expansion (Class B, AtoN & Voyage Tracking)

The first build consumed two message types. This section records the expansion
to the full vessel-relevant set, and the tables and rules that came with it.

### 16.1 Subscription

`AIS_MESSAGE_TYPES` now requests six types, in two tiers:

| Tier | Message type | Why |
|---|---|---|
| 1 | `PositionReport` | Class A position (types 1/2/3) |
| 1 | `StandardClassBPositionReport` | Class B position (type 18) |
| 1 | `ExtendedClassBPositionReport` | Class B position + name/type/dims (type 19) |
| 2 | `ShipStaticData` | Class A identity, IMO, dimensions, voyage |
| 2 | `StaticDataReport` | Class B identity (type 24) |
| 2 | `AidsToNavigationReport` | Navigational marks (type 21) |

Changes in `ingest.py` (`DEFAULT_MESSAGE_TYPES`), `.env` and `.env.example`.

### 16.2 Silver tables

Three new tables, each carrying the envelope's `MetaData` alongside the message:

| Table | Source | Notes |
|---|---|---|
| `silver_class_b_positions` | types 18, 19 | no nav status / ROT — Class B has neither field |
| `silver_class_b_static` | type 24 | stores `report_a_valid` / `report_b_valid` separately |
| `silver_aids_to_navigation` | type 21 | all three type-ish fields kept verbatim |

Plus `silver_ship_static` gained the ETA components, `eta_resolved_at`, a report
timestamp (`ts_utc`) and the `MetaData` fields.

### 16.3 Class B static has two halves

aisstream delivers type 24 as **one** envelope containing both `ReportA` and
`ReportB` (raw AIS sends them as two messages), and each half carries its own
`Valid` flag. `ReportB` is very often invalid — all-zero dimensions, empty call
sign. Both flags are stored and the Gold layer trusts each half independently,
so an invalid `ReportB` cannot inject zero dimensions.

### 16.4 Class B in the Gold layer

Both transponder classes share `fact_position_reports`, distinguished by
`transponder_class` (`'A'` / `'B'`) and `position_source` (the exact message
type). Class B rows have `navigational_status_code = NULL`, because the field
does not exist in those messages.

**Downgrade protection — the subtle part.** Class B carries no IMO and often no
dimensions, so a naive "newest report wins" would let a fresh Class B broadcast
erase detail already learned from a Class A type-5 message. Two mechanisms stop
that:

- Within a run, each field resolves independently to its newest **non-null**
  value: `arg_max(field, received_at) FILTER (WHERE field IS NOT NULL)`.
- Across runs, the `MERGE` writes `COALESCE(new, existing)`.

An early version picked the newest observation *row* per MMSI, which would have
silently dropped a richer older Class A record whenever a sparser Class B report
arrived in the same window. The per-field resolution above is the fix.

### 16.5 Voyage tracking (`fact_voyage_updates`)

A vessel re-broadcasts type-5 every few minutes, but its destination, ETA and
draught change only a handful of times per trip. A row is written **only when
the state actually changes**, so the table is a compact event log rather than a
copy of every broadcast.

- A field is compared against the last value *known* for that vessel: the
  previous report in the window, or what is already stored.
- **A NULL means "not restated", never "cleared"**, implemented with
  `last_value(x IGNORE NULLS) OVER (... ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)`.
- Each emitted row is a **complete snapshot** — untouched fields are carried
  forward — so any row can be read on its own without a self-join.
- Idempotent: besides the change test, an anti-join on `(mmsi, reported_at)`
  makes a repeated or rewound window a no-op.

`dim_vessel` keeps the latest values as a cache, and `voyage_updated_at` records
when the voyage last **changed**, not when it was last re-broadcast.

### 16.6 Aids to Navigation (`dim_aid_to_navigation`)

AtoN are navigational marks, not ships, and identify themselves with
MMSI-range numbers (typically `99xxxxxxx`). They get their own dimension and are
kept **out** of `dim_vessel` and `fact_position_reports` so vessel counts and
averages stay clean. Same SCD Type 1 contract as `dim_vessel`.

Names consisting only of `'@'` (the AIS padding character) are stored as NULL, a
nameless mark still gets a row, and zero dimensions become NULL length/width
rather than a fake 0 m mark.

**aisstream is not currently relaying type 21.** Verified across ~30,000 live
messages in three receiver-dense regions, both with a type-21-only filter and
with all 25 types subscribed: zero AtoN, zero `UnknownMessage`. The table is
therefore defined, parsed and loaded, but stays empty in practice. No code
change is needed if the feed starts carrying it.

### 16.7 Verification

| Suite | What it covers |
|---|---|
| `task2_schema_test` | fresh build, in-place upgrade, identical column order, FK-safe reset |
| `task3_silver_test` | 17-envelope synthetic suite over the new streams (~60 assertions) |
| `task4_gold_test` | Class B in Gold, downgrade protection (within and across runs), star integrity |
| `task5_aton_test` | AtoN dimension, `'@'` names, position-only updates, vessel separation |
| `task6_voyage_test` | change detection, snapshot carry-forward, NULL handling, rewound window |
| `ais_transform_test` | the original 6-pass regression, still green |
| `ais_selftest` | ingest self-tests |
| `ais_integration_test` | daemon + concurrent serving publish, 3 phases |

Live end-to-end (150 s, three receiver-dense regions, ~7,800 messages):

- **6,033 position facts → A: 5,099 / B: 934**, matching Silver exactly.
- **0** orphan facts, **0** duplicate `report_id`, **0** dead-letters.
- `dim_vessel` reached 5,809 vessels, 97 % carrying a name.
- **879 voyage rows for 879 vessels with voyage information** — one per vessel,
  i.e. no row written for a repeated broadcast.
- Only 2 of 5,809 vessels transmitted both classes; `ExtendedClassBPositionReport`
  is genuinely rare (1 versus 943 type-18 in 150 s).

### 16.8 Schema migration

The schema is **self-migrating**. `10_schema.sql` is idempotent and ends with an
`ALTER TABLE ... ADD COLUMN IF NOT EXISTS` block, so running the daemon or the
transform against an older database upgrades it in place — no manual step. New
columns are appended in the same order as the `CREATE` statements, so a migrated
database has the same column order as a fresh one, and every load uses explicit
column lists.

### 16.9 Serving artifact

`publish.SERVING_TABLES` now publishes the whole Gold star schema: `dim_vessel`,
`dim_port`, `dim_maritime_area`, `dim_date`, `dim_aid_to_navigation`,
`fact_position_reports`, `fact_voyage_updates`, `fact_vessel_activity`,
`fact_port_calls`, `fact_daily_vessel_activity`. Silver is not published — it is
internal staging.

A `both` mode was added alongside `duckdb` and `parquet`, so a single refresh
can emit the serving database **and** the Parquet folder. It is the shipped
default. The database swap runs first (it is the atomic one), and
`GoldPublisher._serving_exists()` treats the publish as complete only when every
configured artifact is on disk — otherwise a half-finished `both` publish, or a
first run with no deltas, would never produce the missing piece.

---

## 17. Position Movement Enrichment (Phase 4)

Phase 4 adds ten derived columns to `fact_position_reports` without creating a
new table. The full implementation record is in
[`ENRICHMENT.md` §8](ENRICHMENT.md#8-phase-4--position-movement-enrichment);
the design points worth remembering are:

- **Scope, not insert-time only.** `30_gold_load.sql` stages the deduplicated
  candidates and records their MMSIs in `_movement_scope`.
  `31_position_movement.sql` recomputes the movement chain for every fact of
  those MMSIs with `LAG`. This is what repairs the predecessor of a row that
  follows a late-arriving report; a pure insert-time calculation cannot.
- **One-time backfill marker.** The `position_movement_v1` row in
  `transform_state` records that legacy facts have been enriched. When the
  marker is absent and facts already exist, the first run backfills every MMSI
  once. `--full-refresh` drops `transform_state`, so the rebuilt facts are
  computed as new rows and the marker is written again.
- **Original AIS values are immutable.** Only the derived columns are updated.
  Impossible jumps are kept and flagged with `is_invalid_movement`, never
  deleted or clamped.
- **Thresholds are SQL parameters.** `AIS_GAP_THRESHOLD_MINUTES` and
  `AIS_MAX_PLAUSIBLE_SPEED_KNOTS` are written into the per-run `_run` temp
  table, so `31_position_movement.sql` has no hard-coded constants.
- **Course change is signed.** The modulo expression yields the shortest turn in
  `[-180, 180)`, so 350° → 10° is `+20`, not `-340`.
- **Quality is structural.** `validate_position_movement()` fails on
  inconsistencies between the derived columns and their formulas, but treats
  signal gaps and invalid movements as analytical counts. An empty fact table
  is a WARN.

---

## 18. Maritime Spatial Enrichment (Phase 5)

Phase 5 adds one nullable `maritime_area_key` column to
`fact_position_reports`. The full implementation record is in
[`ENRICHMENT.md` §9](ENRICHMENT.md#9-phase-5--maritime-spatial-enrichment); the
design points worth remembering are:

- **Logical reference, not a database FK.** DuckDB cannot add a foreign key
  with `ALTER TABLE`, so a constraint declared only in `CREATE` would exist on a
  fresh database but not on the live upgraded one. The Phase 5 quality check
  validates `orphan_keys` and `invalid_coordinates_with_key` instead.
- **Geometry stays in Silver.** `silver_maritime_areas` keeps the polygon and
  its RTREE index. `dim_maritime_area` keeps the key and descriptive attributes,
  which keeps the serving artifact small.
- **The RTREE is rebuilt after a bulk reload.** `17_reference_areas.sql` uses
  DELETE + INSERT. `reference.load_all()` drops and recreates
  `idx_silver_maritime_areas_geom` inside the same transaction when
  `load_maritime_areas()` reports `loaded`, so a large replacement cannot leave
  a bloated or stale index. A skipped reload leaves the index untouched; the
  schema script still creates it when missing. See
  [`ENRICHMENT.md` §16](ENRICHMENT.md#16-hardening-phase-4--reference-freshness).
- **`ST_Covers`, not `ST_Contains`.** A point exactly on a polygon boundary
  still matches.
- **Overlap resolution is deterministic.** When a point falls inside several
  Marine Regions unions (joint regimes, overlapping claims), the smallest
  `area_km2` wins, with `source_area_id` as the tie-break.
- **Scope plus a reference signature.** New facts are enriched through
  `_position_candidates`. Legacy facts are backfilled once
  (`position_maritime_area_v1`). A reference reload changes the stored load
  timestamp in `transform_state.last_received_at`, which widens the scope to
  every fact so stale keys are cleared or reassigned.
- **Unmatched is valid.** Invalid coordinates and points outside every polygon
  get `NULL`, and are counted. Only an orphan key or a key on an invalid
  coordinate fails the quality check.
- **No new configuration.** The step reuses the reference data and the
  `spatial` extension already required by Phase 1.

---

## 19. Vessel Activity Segmentation (Phase 6)

Phase 6 adds the derived fact table `fact_vessel_activity`. The full
implementation record is in
[`ENRICHMENT.md` §10](ENRICHMENT.md#10-phase-6--vessel-activity-segmentation);
the design points worth remembering are:

- **Thresholds are configuration.** `AIS_ACTIVITY_STATIONARY_MAX_KNOTS`,
  `AIS_ACTIVITY_SLOW_MAX_KNOTS` and `AIS_ACTIVITY_HIGH_SPEED_MIN_KNOTS`
  (defaults `0.5`, `3.0`, `15.0`) are written into the per-run `_run` temp
  table. `33_vessel_activity.sql` contains no speed literals.
- **Reported speed drives the state.** Classification uses
  `speed_over_ground`, the direct AIS measurement. Distance and average speed
  use the Phase 4 Haversine distance, so the fact answers both "what did the
  vessel report?" and "what did it actually cover?".
- **A gap is its own segment.** A `is_signal_gap` observation is classified
  `SIGNAL_GAP`, so no segment spans an unreported period. The jump into a
  segment is excluded from `distance_nm`, keeping distance and duration over
  the same interval.
- **Whole-vessel rebuild.** `_position_candidates` provides the affected
  MMSIs, but the SQL deletes and recomputes every segment of those vessels.
  A late-arriving observation can change the predecessor chain and therefore
  any boundary after it; a tail-only append would be wrong.
- **Threshold signature in the marker.** `vessel_activity_v1` stores a
  SHA-256-derived timestamp signature of the three boundaries in
  `transform_state.last_received_at`. A changed configuration widens the scope
  to every vessel, so segments never keep a stale state.
- **Coverage is a hard check.** `validate_vessel_activity()` requires
  `SUM(position_count)` to equal the position-fact count, segments not to
  overlap, and every metric to agree with its timestamps and counts. Inherited
  out-of-range coordinates are a WARN because Phase 5 already reports them.
- **Surrogate IDs are rebuild-local.** `activity_id` is assigned by a sequence
  each time a vessel is rebuilt; it is not a stable natural key. Consumers that
  need a stable identifier should use `(mmsi, activity_start_timestamp,
  activity_state)`.
- **Gap-threshold coupling.** `SIGNAL_GAP` comes from Phase 4's
  `is_signal_gap`. Changing `AIS_GAP_THRESHOLD_MINUTES` does not recompute
  existing movement flags, so a full refresh is required after changing it.

---

## 20. Port Detection and Port Calls (Phase 7)

Phase 7 adds the derived fact table `fact_port_calls` and three derived columns
on `fact_position_reports`. The full implementation record is in
[`ENRICHMENT.md` §11](ENRICHMENT.md#11-phase-7--port-detection-and-port-calls);
the design points worth remembering are:

- **Two steps, two markers.** `34_position_port.sql` writes the observation
  (`port_key`, `distance_to_port_nm`, `within_port_radius`) and is tracked by
  `position_port_v1`. `35_port_calls.sql` infers visits and is tracked by
  `port_calls_v2`. The observation is the contract between them.
- **Being near a port is not a visit.** A call needs a maximal consecutive run
  with the same in-radius port and an observed dwell of at least
  `AIS_MIN_PORT_DWELL_MINUTES`. Leaving, re-entering or changing port area
  starts a new run. An open run shorter than the minimum is not a call.
- **Contiguous jitter merges; real departures do not.** Two presence runs merge
  only when no observation outside every radius sits between them and their
  ports are at most `AIS_PORT_AREA_RADIUS_NM` apart. The merged visit reports
  the dominant port and recomputes its metrics from the underlying runs. This
  keeps a Singapore berth-drift stay as one call without hiding a departure.
- **Thresholds are configuration.** `AIS_PORT_DETECTION_RADIUS_NM` (default
  `3.0`), `AIS_MIN_PORT_DWELL_MINUTES` (default `10.0`),
  `AIS_PORT_AREA_RADIUS_NM` (default `5.0`) and
  `AIS_DESTINATION_MATCH_RADIUS_NM` (default `15.0`) live in the per-run `_run`
  temp table; the SQL contains no literals. The defaults are tuned to the short
  Singapore snapshot and should be raised for production traffic.
- **Nearest port wins deterministically.** A degree bounding box narrows
  `dim_port`, the exact Haversine distance is computed with the Phase 4
  formula, and `port_key` breaks ties. Outside the radius the fact is
  explicitly reset to `NULL`/`NULL`/`FALSE`, so shrinking the radius cannot
  leave a stale key behind.
- **Arrival and departure are evidence-bounded.** Arrival is the first
  in-radius observation; departure is the last. `is_open` distinguishes a
  completed visit from one cut off by the end of the data, where the departure
  columns hold the last known inside position rather than an invented crossing.
- **Confidence reuses the Phase 6 slow bound.** `HIGH` needs at least three
  observations and a maximum reported speed within
  `AIS_ACTIVITY_SLOW_MAX_KNOTS`; `MEDIUM` needs two; `LOW` is a single
  observation (only with a zero minimum dwell).
- **Destination validation is evidence, not a gate.** The latest voyage
  destination at or before arrival is normalized, resolved to a reference port
  (exact code, exact name, or a 5-character code at the start/end of a longer
  token), and compared with the detected port. `MATCHED` / `UNMATCHED` /
  `MISSING` / `INVALID_FORMAT` are recorded; they never override the spatial
  detection. A broad code such as `SGSIN` matches a terminal such as `SGTPG`
  when they are in the same country and within `AIS_DESTINATION_MATCH_RADIUS_NM`.
  The country guard prevents cross-border matches. `zone_code` is not used: the
  Upply zone is a broad region (`AS-SIN` spans 13 countries), not a local port
  area, so matching on it would create false links.
- **Dwell/area/destination changes are cheap.** Because the two signatures are
  independent, changing only the dwell, port-area radius or destination radius
  rebuilds calls without re-running the spatial match. Changing the detection
  radius or the port-reference content invalidates both markers.
- **Reference freshness is content-based.** The Phase 7 markers fingerprint
  `dim_port` by the columns enrichment reads (code, name, country and
  coordinates) instead of `max(source_loaded_at)`. A reload that patches ports
  without advancing the timestamp still invalidates both markers; a
  timestamp-only refresh (or a zone-only change) does not force a rebuild. The
  first run after the upgrade rebuilds all port calls and daily rows once
  because the signature input changed. See
  [`ENRICHMENT.md` §16](ENRICHMENT.md#16-hardening-phase-4--reference-freshness).
- **Logical port reference.** `fact_position_reports.port_key` and
  `fact_port_calls.port_key` are logical references to `dim_port.port_key`, like
  Phase 5's `maritime_area_key`. The quality checks enforce referential
  integrity because DuckDB cannot add a foreign key with `ALTER TABLE`.
- **Surrogate IDs are rebuild-local.** `port_call_key` is assigned by a sequence
  each time a vessel is rebuilt. Consumers that need a stable identifier should
  use `(mmsi, arrival_timestamp, port_key)`.
- **Coverage can legitimately be less than the in-radius count.**
  `SUM(positions_inside_port)` excludes runs shorter than the minimum dwell, so
  it may be below the number of `within_port_radius = TRUE` facts. It must
  never exceed it.

---

## 21. Daily Aggregation and `dim_date` (Phase 8)

Phase 8 adds the analytical roll-up: a locally generated `dim_date` dimension
and `fact_daily_vessel_activity` at the grain **(vessel, UTC date)**. The full
implementation record is in
[`ENRICHMENT.md` §12](ENRICHMENT.md#12-phase-8--daily-aggregation-and-dim_date);
the design points worth remembering are:

- **Files.** `sql/36_date_dimension.sql` generates the calendar;
  `sql/37_daily_vessel_activity.sql` builds the daily fact; `sql/10_schema.sql`
  adds both tables; `sql/00_reset.sql` drops them on `--full-refresh`;
  `settings.py` holds the default range; `publish.py` includes both;
  `tests/test_daily_activity.py` holds 20 tests.
- **A local calendar, not a download.** `dim_date` is deterministic, so it is
  generated from `generate_series` for an inclusive range. `date_key` is
  `YYYYMMDD`; `week` and `day_of_week` are ISO 8601 (Monday `1` … Sunday `7`).
  The default range is `2000-01-01 .. 2100-12-31` (36,890 rows).
- **Self-healing.** The dimension is rebuilt only when the `dim_date_v1` marker
  is missing, the range signature changed, the table is empty, or its row
  count/min/max no longer match the range. A manually deleted day is restored
  on the next run.
- **The grain is vessel-day with evidence.** A daily row exists only when the
  vessel has at least one timestamped position fact on that UTC date.
  `position_count` is therefore never zero.
- **Distance excludes the cross-midnight leg.** The first observation of each
  day carries `distance_from_previous_nm` from the previous day; that leg is
  attributed to neither day, so distance and position count cover the same
  interval.
- **Time is prorated, not duplicated.** Phase 6 activity segments and Phase 4
  gap intervals are split at midnight and attributed to the day in which the
  minutes actually elapsed. `SIGNAL_GAP` segment durations are excluded from
  activity and measured from the silence interval instead, so unreported time
  is counted exactly once.
- **Port metrics use arrival.** `port_calls_count` counts calls whose
  `arrival_timestamp` falls on the date; `unique_ports_visited` is the distinct
  `port_key` among them. A multi-day visit is attributed to the day it began.
- **Speeds use the reported value.** Average and maximum are computed from
  `speed_over_ground`, the same input as Phase 6 classification.
- **Whole-vessel rebuilds.** A normal run scopes the MMSIs with new facts and
  rebuilds each one's entire daily history, because a late arrival can change
  any day's distance, activity boundary, gap or call. The scope widens to every
  vessel for the one-time backfill (`daily_activity_v1` missing) or any
  configuration change.
- **Two markers.** `dim_date_v1` fingerprints the date range;
  `daily_activity_v1` fingerprints the three activity thresholds, the port
  radius, the minimum dwell, the port-reference load timestamp and the date
  range.
- **Logical calendar reference.** `fact_daily_vessel_activity.date_key` is a
  logical reference to `dim_date.date_key`; `mmsi` keeps its real FK to
  `dim_vessel`. The daily validator enforces both references.
- **Cross-source quality checks.** The validator proves every timestamped
  position is counted exactly once, daily activity minutes do not exceed the
  Phase 6 timed segments, daily gap minutes do not exceed the Phase 4 gap
  intervals, and every port call is counted on its arrival date. The
  activity/gap comparisons are one-sided because a segment on a day with no
  position has no daily row.
- **Serving.** `publish.SERVING_TABLES` now has ten tables (five dimensions and
  five facts); both Phase 8 tables appear in the serving DuckDB and the Parquet
  folder.

---

## 22. Data Quality and Testing (Phase 9)

Phase 9 adds a read-only, warehouse-wide audit in `quality.py` and an optional
`--quality-report` hook on the transform. The full implementation record is in
[`ENRICHMENT.md` §13](ENRICHMENT.md#13-phase-9--data-quality-and-testing); the
design points worth remembering are:

- **One audit, 30 checks.** The per-phase validators already run during the
  transform. `quality.run_checks(con)` adds the cross-cutting checks from the
  Phase 9 specification: 9 referential, 6 uniqueness, 4 temporal, 6 geographic
  and 5 movement checks.
- **Read-only.** Every check is a SELECT, so the audit can target the warehouse
  (when no writer holds it) or the serving copy. It never mutates data.
- **SKIP, not crash, on a partial database.** A check whose required tables are
  absent is reported as SKIP. A database with no tables at all returns an
  overall `SKIP`.
- **Status semantics.** `FAIL` means a real integrity violation. `WARN` covers
  the movement anomalies Phase 4 intentionally keeps and flags (impossible
  speed, zero-time jump, `is_invalid_movement` rows). `PASS` is clean, and
  `SKIP` means nothing was checked.
- **The specification's two referential checks are present** —
  `fact_port_calls.port_key -> dim_port.port_key` and
  `fact_position_reports.maritime_area_key -> dim_maritime_area` — plus the
  same logical-reference pattern for the position port key and the daily date
  key, and the real `mmsi` FKs on every fact.
- **Uniqueness covers the specification's three keys** —
  `dim_port.port_code`, `dim_maritime_area.source_area_id` and
  `fact_port_calls.port_call_key` — plus `dim_vessel.mmsi`, `dim_date.date_key`
  and the daily `(mmsi, date_key)` grain.
- **Temporal checks follow the spec exactly.** `arrival < departure`,
  `previous_timestamp <= timestamp`, `elapsed_seconds >= 0`, and activity
  segments that do not end before they start.
- **Geographic checks cover every coordinate column**, not just positions:
  port calls, activity segments, ports, maritime-area centroids and AtoN.
- **Movement thresholds match the transform.** The flag-consistency check uses
  `AIS_MAX_PLAUSIBLE_SPEED_KNOTS` (default `60.0`). Run the audit after a
  transform, or pass `--max-plausible-speed-knots`, so stored flags and the
  audit use the same ceiling. A distance above half the Earth's circumference
  (`10,800` nm) is treated as an impossible distance.
- **CLI behaviour.** `python quality.py --db <file> [--json report.json]` exits
  `1` only on `FAIL`; `WARN` and `SKIP` exit `0`. `transform.py
  --quality-report` logs the summary and WARN/FAIL checks, and returns `1` on
  `FAIL`.
- **Live result.** The warehouse and the serving copy both report `PASS`, 30/30
  checks, 0 violations. The live snapshot has no invalid-movement rows, so the
  movement checks are clean rather than WARN.
- **Tests.** 19 new tests in `tests/test_quality.py`; the full suite is now
  135 tests.

---

## 23. Analytical Validation (Phase 10)

Phase 10 proves the finished model answers the specification's analytical
questions. `analytics.py` is a read-only catalogue of 17 named queries grouped
into five sections. The full implementation record is in
[`ENRICHMENT.md` §14](ENRICHMENT.md#14-phase-10--analytical-validation); the
points worth remembering are:

- **One query per question.** Vessel movement (distance, activity, stationary
  time, AIS gaps), maritime traffic (area observations, area vessels, daily
  traffic), ports (visits, visitors, dwell, repeat visits), voyages (reported
  destination, destination presence, between-call intervals) and data quality
  (destination matches, area coverage, speed differences).
- **Read-only.** Every query is a `SELECT`, so the report can target the
  warehouse when no writer holds it or the serving copy.
- **PASS / PARTIAL / SKIP.** `PASS` means every query ran, `PARTIAL` means some
  tables were missing, and `SKIP` means the database is empty. A per-query
  `EMPTY` result is valid and does not lower the overall status — the short
  Singapore snapshot has no AIS gaps, no repeat port visits and no two-call
  vessels.
- **Distance comes from positions, not the daily fact.** Summing
  `fact_position_reports.distance_from_previous_nm` keeps the cross-midnight leg
  that `fact_daily_vessel_activity` deliberately excludes.
- **Speed differences are thresholded.** `--speed-difference-knots` (default
  `5.0`) sets what counts as a material reported-vs-calculated disagreement.
- **Live result.** Warehouse and serving copy both return `PASS` with 17/17
  queries, 0 skipped and 3 empty results. Singapore leads the snapshot with 295
  observations and 114 vessels; Tanjong Pagar leads the ports with 16 visits;
  100% of positions map to a maritime area; no comparable speed pair differs by
  more than 5 knots.
- **CLI behaviour.** `python analytics.py --db <file> [--json report.json]
  [--section ...] [--limit N]` always exits `0`; it is a report, not a gate.
- **Tests.** 17 new tests in `tests/test_analytics.py`; the full suite is now
  152 tests.

---

## 24. Known Limitations and Production Hardening

The Phase 10 review (the two review files under `docs/`) raised 13 remaining
issues. Phase 1 documents the decisions; the code fixes are sequenced so each
one can be developed and tested in isolation. Nothing in Phase 1 changes runtime
behaviour.

| # | Issue | Decision | Phase |
|---|---|---|---|
| 1 | `voyage_id` / `created_at` not on `fact_position_reports` | Documented deviations (13.18-13.19); use an ASOF join to `fact_voyage_updates` when needed | 1 |
| 2 | Port jitter in dense clusters; broad destination codes report `UNMATCHED` | **Fixed in Phase 2:** contiguous same-area runs merge; destinations resolve to a port and match by code/name or same-country radius. Real departures are never merged, cross-border matches are blocked, and the broad Upply zone is not used. See ENRICHMENT §11.14 | 2 |
| 3 | Whole-vessel rebuild cost as history grows | Keep the algorithm for correctness; cycle timing (added in Phase 3) and document the future lookback-window path | 1, 3 |
| 4 | Unbounded Bronze growth | **Fixed in Phase 5:** opt-in, watermark-safe `maintenance.py --prune-bronze`; the default keeps everything. See ENRICHMENT §17 | 5 |
| 5 | Port-reference reload missed when `source_loaded_at` does not advance | **Fixed in Phase 4:** the Phase 7/8 markers fingerprint the `dim_port` columns enrichment reads instead of the loader timestamp. See ENRICHMENT §16 | 4 |
| 6 | `activity_id` / `port_call_key` reassigned on rebuild | Documented as run-scoped; natural keys documented in `STAR_SCHEMA.md` | 1 |
| 7 | Live validation limited to a ~25-minute snapshot | **Fixed in Phase 6:** `soak.py` runs a deterministic multi-day, multi-region fixture through the real transform (outage/catch-up, watermark-safe prune, publish, quality/analytics, full-refresh comparison); `SOAK_RUNBOOK.md` covers the live soak. See ENRICHMENT §18 | 6 |
| 8 | Abrupt stop can skip the final publish | **Fixed in Phase 3:** the immediate startup catch-up publishes pending rows, and the task watchdog turns a dead background task into the graceful drain/final publish. See ENRICHMENT §15 | 3 |
| 9 | Transform cycle latency and resource contention | **Fixed in Phase 3:** every cycle is timed and logged, an overrun warns, and cycles are serialised by the publisher task plus a lock. See ENRICHMENT §15 | 3 |
| 10 | DELETE+INSERT rebuilds and file/WAL growth | **Fixed in Phase 5:** `maintenance.py` reports file/WAL/block sizes and offers `CHECKPOINT`; DuckDB reuses freed blocks but does not shrink the file, so `VACUUM` is not offered. See ENRICHMENT §17 | 5 |
| 11 | CRS persistence, RTREE maintenance and reference write-lock | **Fixed in Phase 4:** the RTREE is rebuilt after a bulk area reload; CRS is already validated as EPSG:4326; the existing lock guidance is kept. See ENRICHMENT §16 | 4 |
| 12 | Out-of-order or fallback timestamps shift neighbouring rows | Inherent to AIS; ordering is deterministic and the whole-vessel rebuild repairs it — document only | 1 |
| 13 | Voyage snapshot reflects only what was known at arrival | Inherent semantic; document only | 1 |

**Phase order:** 1 (docs), 2 (port semantics), 3 (daemon robustness),
4 (reference freshness), 5 (retention/maintenance), 6 (long-run validation,
complete). All six hardening phases are complete.

The scaling path for whole-vessel rebuilds, if it is ever needed, is a bounded
per-vessel lookback window: rebuild only the period before the earliest new fact
that can affect an open segment, port call or daily proration. It is not
implemented; the current whole-vessel rebuild is the correct baseline and the
cycle timing added in Phase 3 will show when it matters.

Phase 1 intentionally defers the optional natural-key uniqueness checks to a
later code phase so it remains documentation-only and cannot change runtime
behaviour.

---

## 25. Retention and Maintenance (hardening Phase 5)

`maintenance.py` is a standalone, opt-in CLI. With no action flag it only
reports; nothing is deleted and no database setting is changed.

**Report.** The database file size, the write-ahead log size, block accounting
from `PRAGMA database_size` (total/used/free blocks and reusable bytes), the
Bronze and dead-letter row counts with their `received_at` range, the transform
watermark, and the ten largest non-internal tables by `estimated_size`.

**Actions.**

| Flag | Effect |
|---|---|
| `--prune-bronze` | delete `raw_ais_stream` rows older than `--days` (asks first) |
| `--days N` | retention window in days, default 30; requires `--prune-bronze` |
| `--checkpoint` | flush the write-ahead log into the database file |
| `--dry-run` | print the plan, change nothing |
| `--yes` / `-y` | skip the prune confirmation prompt |

**Watermark safety.** `received_at` is naive UTC. The requested cutoff is
`now - days`. If the transform watermark is older than that cutoff, the cutoff
is clamped to the watermark, so no row at or after the watermark is deleted.
The transform window is inclusive (`BETWEEN from_ts AND to_ts`) and the
watermark is its `to_ts`, so rows strictly older than the watermark have been
processed. If Bronze has rows but `transform_state` has no watermark (or a NULL
one), the command refuses; an empty Bronze table needs no watermark. A prune is
followed automatically by `CHECKPOINT`.

**Checkpoint, not VACUUM.** In DuckDB 1.5.6 a `DELETE` frees blocks for reuse
but does not shrink the file, and `VACUUM` runs without reclaiming file size.
The CLI therefore offers `CHECKPOINT` (which flushes the WAL) and reports
reusable blocks instead of pretending to compact. Reclaiming disk space needs
an export/rebuild, which is out of scope.

**What is not done.** `dead_letter_queue` is reported but not pruned. There is
no background job or scheduler: pruning is a manual (or external scheduler)
operation. Pruning is irreversible; `transform.py --full-refresh` can only
rebuild from the Bronze rows that still exist.

**Exit codes.** `0` success, `1` a maintenance action failed or was refused,
`2` usage error or database not found, `3` the warehouse is still open (stop the
daemon first). The report opens read-only; mutating actions need the exclusive
write lock.

**Tests.** 29 new tests in `tests/test_maintenance.py` cover reporting, the
human size formatter, cutoff selection, watermark clamping, the at-watermark
boundary, no-watermark refusal (including a NULL watermark), an empty table, a
missing table, an aware `now`, direct apply/no-op, report-only read-only open,
dry-run, `--yes`, the prompt (yes/no), prune auto-checkpoint, checkpoint-only,
dry-run checkpoint, missing Bronze, missing database, lock and generic open
failures, `--days` validation, and `AIS_DB_PATH` fallback. Full suite at the
end of Phase 5: **206 tests pass** (224 after Phase 6). The live warehouse and
`data/` were not touched; the CLI was also smoke-tested against a temporary
database.

---

## 26. Long-Run Validation (hardening Phase 6)

Phase 6 closes issue 7 from §24. The only live evidence was a ~25-minute
single-region snapshot, so the pipeline had not been shown to stay correct over
many days, many regions and repeated incremental cycles.

Because the daemon cannot be started in development and the API key must not be
used, the phase has two tracks:

| Track | Artifact | Runs in the test suite? | Starts the daemon? | Reads the API key? |
|---|---|---|---|---|
| Offline soak | `soak.py` | Yes (18 tests) | No | No |
| Live soak | `docs/SOAK_RUNBOOK.md` | No | Yes (operator) | Yes, `.env` only |

### 26.1 Offline harness (`soak.py`)

`soak.py` generates deterministic synthetic AIS traffic for four regions with
real port coordinates:

| Region | Port | Area |
|---|---|---|
| Singapore | `SGSIN` | `SOAK-SG` |
| Rotterdam | `NLRTM` | `SOAK-NL` |
| Houston | `USHOU` | `SOAK-US` |
| Shanghai | `CNSHA` | `SOAK-CN` |

Each region gets `--vessels-per-region` vessels; even-indexed vessels are Class A
(`PositionReport` / `ShipStaticData`) and odd-indexed vessels are Class B
(`StandardClassBPositionReport` / `StaticDataReport`). Every vessel performs one
port call per day (four observations 20 minutes apart inside the 3 nm radius)
and one fast transit (four one-hour observations at 18 knots reaching 72 nm),
so the fixture exercises all four activity bands, signal gaps, movement metrics,
port proximity, port calls, destination validation, voyage updates and daily
activity.

The harness then drives the same `transform.run_transform` the daemon uses
through `days * cycles_per_day` cycles, simulating one outage (a cycle that
inserts nothing) followed by a catch-up cycle. After the cycles it inserts a
genuinely unprocessed catch-up batch, attempts a prune before transforming it,
and verifies the prune clamped to the watermark, deleted only processed rows,
preserved the batch and left the watermark unchanged. It then transforms the
batch normally and confirms the watermark advanced to it.

Finally it publishes a serving artifact and verifies its row counts against the
warehouse, runs the Phase 9 quality audit and Phase 10 analytics report, and
compares every Gold table with a second database built by a single
`--full-refresh` transform. The comparison excludes surrogate keys and
wall-clock `created_at` columns and rejoins natural `port_code` /
`source_area_id` keys, so it tests convergence rather than insertion order.

The report is `PASS` only when every criterion is true. The reference run
(3 days, 4 regions, 2 vessels/region, 3 cycles/day) produces 216 Bronze rows,
200 position facts, 24 port calls and 32 vessel-days, with quality `PASS`,
analytics `PASS`, a clamped prune that keeps 8 unprocessed rows, a verified
serving DuckDB and a full-refresh `match`, in ~10.5 s.

### 26.2 Safety

- With no `--db` the harness creates a new database in a temporary directory and
  removes it afterwards.
- The live warehouse (`AIS_DB_PATH` / `data/maritime_prod.duckdb`) and serving
  artifact (`AIS_SERVING_DB` / `data/maritime_serving.duckdb`) are refused
  before any file is created.
- It never starts `ingest.py`, never reads `AISSTREAM_API_KEY` and never installs
  the spatial extension. If spatial is unavailable the maritime-area checks are
  reported as skipped rather than failing.

### 26.3 CLI

```bat
python soak.py                                      :: 3 days, 4 regions, temp DB
python soak.py --days 7 --vessels-per-region 3
python soak.py --db soak.duckdb --keep --report soak_report.json
```

Flags: `--db`, `--days`, `--regions`, `--vessels-per-region`,
`--cycles-per-day`, `--seed`, `--outage-cycle`, `--prune-days`, `--publish`,
`--no-areas`, `--no-compare`, `--overwrite`, `--keep`, `--report`,
`--log-level`. Exit codes: `0` PASS, `1` a check failed, `2` usage error, `3`
unsafe path.

### 26.4 Live runbook

[`SOAK_RUNBOOK.md`](SOAK_RUNBOOK.md) documents the operational track: pre-flight
checks, four-region bounding boxes, first-hour checks, the monitoring cadence,
acceptance criteria (72+ continuous hours, two or more regions, no unhandled
task death, no quality `FAIL`, monotonic watermark, verified publish, safe
retention, bounded resources, graceful restart and reconnect), a failure-handling
matrix, shutdown/post-run analysis and key-handling rules.

### 26.5 Validation

- 18 new tests in `tests/test_soak.py` cover the safety guards (warehouse,
  serving, run-level and CLI), deterministic fixtures, both transponder classes,
  region/vessel coverage, catch-up ordering, cycle grouping, unknown regions,
  order-independent fingerprints, difference/match detection, a small
  end-to-end soak with publish and full-refresh comparison, existing-database
  refusal, invalid `--prune-days`, unknown publish modes, and the CLI JSON
  report plus temporary-database cleanup.
- Full suite after Phase 6: **224 tests pass**.
- The live warehouse and `data/` were not touched; every run used a temporary
  database.

### 26.6 Acceptance checklist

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
