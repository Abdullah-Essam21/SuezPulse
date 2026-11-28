# Long-run soak and validation runbook

This runbook covers hardening **Phase 6**: proving that the enrichment pipeline
stays correct and bounded over multiple days and multiple regions, instead of
the original ~25-minute single-region snapshot.

There are two tracks:

| Track | What it proves | Needs the daemon? | Needs the API key? |
|---|---|---|---|
| **Offline soak** (`soak.py`) | The transform, enrichment, retention, publish and audit layers converge over many incremental cycles, an outage/catch-up, a prune and a full refresh. | No | No |
| **Live soak** (this runbook) | The real feed, reconnect logic, scheduler, disk and memory stay healthy over days. | Yes | Yes, in `.env` only |

The offline track is the repeatable gate. The live track is an operational
exercise and is never run by an automated test.

---

## 1. Offline soak harness

`soak.py` generates deterministic synthetic AIS traffic for Singapore,
Rotterdam, Houston and Shanghai. It drives the same `transform.run_transform`
the daemon uses and then runs the Phase 9 quality audit, the Phase 10 analytics
report, a serving publish, a watermark-safe Bronze prune and a full-refresh
comparison.

### 1.1 Quick start

```bat
:: default: 3 days, 4 regions, 2 vessels/region, temp database
python soak.py

:: write the full JSON report as well
python soak.py --report soak_report.json

:: keep the database for inspection
python soak.py --db soak.duckdb --keep

:: larger run
python soak.py --days 7 --vessels-per-region 3 --report soak_7d.json
```

The harness never starts `ingest.py`, never reads `AISSTREAM_API_KEY` and never
opens the live warehouse or serving artifact. With no `--db` it creates a new
database in a temporary directory and removes it afterwards.

### 1.2 What the fixture contains

- **Four regions** with real port coordinates: `SGSIN`, `NLRTM`, `USHOU`,
  `CNSHA`.
- **Two vessels per region** by default: even-indexed vessels are Class A
  (`PositionReport` / `ShipStaticData`), odd-indexed vessels are Class B
  (`StandardClassBPositionReport` / `StaticDataReport`).
- **One port call per vessel per day**: four observations inside the 3 nm
  radius over 60 minutes, then four one-hour transit observations at 18 knots.
- **Destination churn**: Class A destinations alternate between the home port
  and another region's port, so the port-call audit sees `MATCHED`,
  `UNMATCHED` and `MISSING`.
- **An outage**: one cycle inserts nothing, the next inserts the delayed
  batches plus its own (catch-up). The transform watermark never advances past
  unprocessed rows.
- **An unprocessed batch after the last cycle**: it is inserted, then a prune is
  attempted before it is transformed. The prune must clamp to the watermark and
  leave it intact.
- **Optional maritime areas**: a synthetic polygon per region. If the DuckDB
  spatial extension is not installed, the area checks are reported as skipped
  instead of failing the soak.

### 1.3 CLI reference

| Flag | Default | Meaning |
|---|---|---|
| `--db PATH` | temp file | Database path. Live warehouse/serving paths are refused. |
| `--days N` | `3` | Fixture days. |
| `--regions LIST` | all four | Comma-separated subset of `singapore,rotterdam,houston,shanghai`. |
| `--vessels-per-region N` | `2` | Vessels per region; odd-indexed vessels are Class B. |
| `--cycles-per-day N` | `3` | Transform cycles per fixture day. |
| `--seed N` | `20260101` | Deterministic fixture seed. |
| `--outage-cycle N` | auto | Cycle index to simulate an outage on; `-1` disables. |
| `--prune-days N` | `1.0` | Retention window for the watermark-safe prune. |
| `--publish MODE` | `duckdb` | `none`, `duckdb`, `parquet` or `both`. |
| `--no-areas` | off | Skip synthetic maritime areas. |
| `--no-compare` | off | Skip the incremental-vs-full-refresh comparison. |
| `--overwrite` | off | Replace an existing `--db` file (never a live artifact). |
| `--keep` | off | Keep the temporary database and serving directory. |
| `--report PATH` | none | Write the full JSON report. |
| `--log-level LEVEL` | `WARNING` | Console verbosity. |

Exit codes: `0` PASS, `1` a check failed, `2` usage error, `3` unsafe path.

### 1.4 Acceptance criteria

The JSON report has a `criteria` array; every entry must be `ok: true` for the
run to be `PASS`.

| Criterion | What it proves |
|---|---|
| `transform_cycles` | Every cycle returned `ok`/`no_bronze`; no exception escaped. |
| `outage_recovery` | An outage cycle is followed by a catch-up cycle. |
| `bronze_fixture_inserted` | Every generated Bronze row reached the warehouse. |
| `dead_letter_queue_empty` | No generated message was quarantined. |
| `position_facts_before_catch_up` | The incremental cycles produced the expected position facts. |
| `prune_watermark_safe` | The prune clamped to the watermark, deleted only processed rows and left the unprocessed batch intact. |
| `catch_up_processed` | The preserved batch was processed afterwards and the watermark advanced to it. |
| `quality_no_failures` | The Phase 9 audit has no `FAIL` (warnings are reported, not hidden). |
| `analytics_ran` | The Phase 10 report is `PASS` or `PARTIAL`, not `SKIP`. |
| `port_calls_detected` | Exactly one closed call per vessel-day. |
| `port_calls_all_regions` | Every selected region produced at least one call. |
| `maritime_areas_assigned` | Every position fact has a maritime area (or the check is skipped because spatial is unavailable). |
| `publish_artifact` | The serving DuckDB/Parquet artifact exists and its row counts match the warehouse. |
| `incremental_matches_full_refresh` | The business content of every comparable Gold table matches a single full-refresh rebuild. |

### 1.5 Reference result

The default run is small enough for a workstation:

```text
Soak: PASS
  fixture: 3 day(s), 4 region(s), 2 vessel(s)/region
  cycles: 9 total, 0 failed, 216 rows inserted
  facts: 200 positions, 24 port calls, 32 vessel-days
  quality: PASS (0 failed, 0 warned, 0 skipped)
  analytics: PASS
  prune: deleted 208 rows, kept 8 unprocessed
  publish: duckdb -> .../serving/maritime_serving.duckdb
  full refresh: match
```

The 216 Bronze rows are 192 regular position facts + 24 static reports, plus
the 8-row catch-up batch. The prune deletes 208 processed rows and keeps the 8
unprocessed ones.

### 1.6 Interpreting failures

- **`incremental_matches_full_refresh` fails.** Look at
  `comparison.tables` in the JSON report. A table entry contains the row count
  and fingerprint on both sides. Reproduce with `--keep` and query the two
  databases. This is the most important signal: it means chunked processing
  and a single rebuild disagree.
- **`prune_watermark_safe` fails.** Check `prune.plan.clamped`,
  `prune.watermark_before` and `prune.preserved_unprocessed`. A `False`
  `clamped` means the requested cutoff was already older than the watermark;
  that is safe but does not exercise the clamp, so increase `--days`.
- **`quality_no_failures` fails.** The report lists `failed_checks`. Run
  `python quality.py --db <kept database>` for the human-readable detail.
- **`maritime_areas_assigned` is skipped.** The DuckDB spatial extension is not
  installed. Install it once with `INSTALL spatial; LOAD spatial;` or run with
  `--no-areas` and accept the skip.
- **`publish_artifact` fails.** Check that the serving directory is writable
  and that no reader holds `maritime_serving.duckdb` open during the swap.

### 1.7 Limitations

- The fixture is synthetic. It exercises the pipeline's logic and scale shape,
  not real AIS noise, duplicate relays or malformed frames.
- It uses one port per region and a simple square maritime area. It does not
  reproduce dense-terminal berth drift or real EEZ boundaries.
- It does not exercise the websocket reconnect path; that is the live track.
- It does not install the spatial extension or download reference datasets.

---

## 2. Live multi-day/multi-region soak

This is an operational procedure. It is not run by the test suite and must not
be started in an environment where the API key or the live warehouse is not
under the operator's control.

### 2.1 Pre-flight

1. **Confirm the daemon is stopped.** DuckDB allows one read-write process per
   file. Check that no `ingest.py` process is running and that
   `data/maritime_prod.duckdb` is not locked.
2. **Back up the warehouse and serving copy.** A soak is a real run; keep a
   copy of the current files and the `.env` outside the project.
3. **Set the subscription area.** Edit `.env` only; never commit it. The
   bounding boxes are `[[south_lat, west_lon], [north_lat, east_lon]]`:

   ```text
   AIS_BOUNDING_BOXES=[[[1.15,103.50],[1.45,104.15]],[[51.80,3.90],[52.10,4.40]],[[29.55,-95.25],[29.90,-94.80]],[[31.05,121.25],[31.45,121.70]]]
   ```

   The four boxes cover Singapore, Rotterdam, Houston and Shanghai. Start with
   one box if the receiver/API quota is tight, then add regions after the first
   stable day. Keep the JSON on one line.
4. **Confirm the retention policy.** The default keeps every Bronze row. For a
   multi-day soak, either leave retention off (and watch disk) or schedule
   `maintenance.py --prune-bronze --days N --yes` only while the daemon is
   stopped. Never prune during the run.
5. **Establish a baseline.** With the daemon stopped:

   ```bat
   python maintenance.py --db data/maritime_prod.duckdb
   python quality.py --db data/maritime_prod.duckdb --json baseline_quality.json
   python analytics.py --db data/maritime_prod.duckdb --json baseline_analytics.json
   ```

6. **Check free disk space.** The warehouse, WAL, serving DuckDB and Parquet
   copies all grow. Keep at least 2–3× the current warehouse size free.

### 2.2 Start and first-hour checks

```bat
python ingest.py
```

Do not run `transform.py`, `quality.py` or `maintenance.py` against the
warehouse while the daemon holds it. Read the serving copy instead.

In the first hour, confirm:

- the log shows the subscription and a non-zero ingest rate;
- the first Gold refresh completes and `data/maritime_serving.duckdb` is
  rewritten;
- `data/serving/` Parquet files appear if `AIS_SERVING_MODE` includes
  `parquet`;
- no `ERROR`/traceback lines, and no growth in `dead_letter_queue`;
- `python quality.py --db data/maritime_serving.duckdb` returns `PASS` or
  explains any `WARN`;
- cycle timings are logged and no cycle overrun warning repeats.

### 2.3 Monitoring cadence

| When | Check |
|---|---|
| Every hour (first 6 h) | Process alive, log tail, serving file mtime, Bronze row growth, disk free. |
| Every 6 h | `quality.py` and `analytics.py` against the **serving** copy; publish lag. |
| Daily | `maintenance.py` report **after stopping the daemon**; WAL/file size, block reuse, watermark, largest tables. |
| Daily | Reconnect/restart test: stop gracefully, confirm the final publish, restart, confirm catch-up. |
| End of soak | Full quality/analytics/maintenance report, archive logs and JSON, compare with the offline soak. |

Useful read-only queries against the serving copy:

```python
import duckdb
con = duckdb.connect("data/maritime_serving.duckdb", read_only=True)
print(con.execute("select count(*) from fact_position_reports").fetchone())
print(con.execute("select max(timestamp_utc) from fact_position_reports").fetchone())
print(con.execute("select count(*) from fact_port_calls").fetchone())
```

`maintenance.py` must run with the daemon stopped. Its report shows the file,
WAL, free blocks, Bronze/DLQ range, watermark and largest tables. Pruning is
opt-in and watermark-safe; `--dry-run` first.

### 2.4 Acceptance criteria for a live soak

A live soak is accepted when **all** of these hold:

- **Duration and coverage:** at least 72 continuous hours and at least two
  regions (four is the target). Record the exact start/end timestamps.
- **No unhandled failure:** no background task died, no unhandled exception
  ended the process, and the watchdog did not have to force a restart.
- **Quality:** no `FAIL` in the final Phase 9 audit. Warnings are triaged and
  recorded; a warning that grows every cycle is a defect.
- **Analytics:** `PASS` or an explained `PARTIAL`; no query errors.
- **Watermark:** monotonic; never moves backwards. The final watermark is at or
  after the last retained Bronze row that was transformed.
- **Publish:** the serving artifact is refreshed after the last cycle, opens
  read-only, and its row counts match the Gold tables at the final refresh.
- **Retention:** if pruning was used, it ran only with the daemon stopped, was
  clamped to the watermark, and never deleted unprocessed Bronze.
- **Resources:** file/WAL growth is explainable by the ingest rate and the
  retention policy; no unbounded queue, memory or log growth.
- **Restart:** at least one graceful stop/start cycle completes, the final
  publish happens, and startup catch-up processes the backlog exactly once.
- **Reconnect:** at least one feed disconnect/reconnect is observed and
  recovered without duplicate facts.

### 2.5 Failure handling

| Symptom | Action |
|---|---|
| `database is locked` | Another writer is open. Stop the other process; do not delete the WAL. |
| Feed disconnects repeatedly | Check network/API status, then the reconnect backoff in the log. Keep the daemon running; the startup catch-up only runs at start. |
| A background task dies | The watchdog should stop the daemon gracefully. Capture the log, restart, and verify catch-up. |
| Quality `FAIL` | Stop the soak, keep the database, run `quality.py --json`, and compare with the offline soak. Do not prune until the cause is understood. |
| Disk pressure | Stop the daemon, run `maintenance.py` report, then `--prune-bronze --dry-run` and `--prune-bronze --days N --yes`. Never prune while the daemon runs. |
| Serving readers see a stale file | Check the publish log and the `.tmp` swap; readers must reopen the file. Do not write to the serving copy. |
| Clock skew / out-of-order rows | The transform orders by `(timestamp_utc, report_id)` and rebuilds whole vessels; record the event and verify the quality audit. |

### 2.6 Shutdown and post-run

1. Stop the daemon with the normal interrupt (Ctrl+C) so it drains the queue and
   publishes the final state. Do not kill the process.
2. Confirm the final `Published serving ...` log line.
3. Run the final audits against the serving copy, then stop-confirmed reports
   against the warehouse:

   ```bat
   python quality.py --db data/maritime_serving.duckdb --json soak_quality.json
   python analytics.py --db data/maritime_serving.duckdb --json soak_analytics.json
   python maintenance.py --db data/maritime_prod.duckdb
   ```

4. Archive `data/logs/`, the JSON reports and the `.env` **with the key
   redacted**.
5. Record the acceptance result and any deviations in
   [`IMPLEMENTATION_NOTES.md`](IMPLEMENTATION_NOTES.md) §26.

### 2.7 Security and data handling

- The API key lives only in `.env`. Never print it, paste it into a report, or
  commit it. Redact it from logs before sharing.
- Do not run the live soak against a warehouse you are not prepared to keep.
  Retention is irreversible: `--full-refresh` cannot restore pruned Bronze.
- The serving copy is the only artifact dashboards should read. The warehouse
  is a single-writer file.
- Keep the offline soak as the repeatable gate; the live soak validates the
  operational envelope, not the transform logic.
