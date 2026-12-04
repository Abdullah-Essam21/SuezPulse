# AIS Maritime Pipeline

Turns the live [aisstream.io](https://aisstream.io) WebSocket feed into a local
DuckDB warehouse and a read-only serving copy for dashboards.

```
aisstream.io -> ingest.py -> Bronze (raw JSON)
                              |
                              v
                        transform.py -> Silver -> Gold (star schema)
                                                      |
                                                      v
                                                publish.py -> serving copy
```

One process (`ingest.py`) runs ingestion, the Gold refresh and the serving
publish on a timer. Stop it with `Ctrl+C`.

## Requirements

- Python 3.10+
- An aisstream.io API key: <https://aisstream.io/account>
- The commands below use Windows `bat` syntax; on macOS/Linux use `cp` instead
  of `copy` and `python3` if needed.

## Quickstart

```bat
:: 1. install dependencies
python -m pip install -r requirements.txt

:: 2. create your config
copy .env.example .env

:: 3. open .env and set AISSTREAM_API_KEY

:: 4. create the database schema
python ingest.py --init-db

:: 5. load ports and maritime areas (first run only)
python reference.py --load

:: 6. start the pipeline
python ingest.py
```

The daemon connects to aisstream.io, stores every message in Bronze, and
refreshes Silver/Gold plus the serving copy every 60 seconds.

## What you get

| Path | Contents |
|---|---|
| `data/maritime_prod.duckdb` | warehouse: Bronze + Silver + Gold |
| `data/maritime_serving.duckdb` | read-only serving copy for dashboards |
| `data/serving/*.parquet` | the same Gold tables as Parquet |
| `data/logs/ingest.log` | daemon log |

Gold tables: `dim_vessel`, `dim_port`, `dim_maritime_area`, `dim_date`,
`dim_aid_to_navigation`, `fact_position_reports`, `fact_voyage_updates`,
`fact_vessel_activity`, `fact_port_calls`, `fact_daily_vessel_activity`.

## Dashboard

After the pipeline has written `data/maritime_serving.duckdb`, start the app:

```bat
streamlit run dashboard/app.py
```

Phase 1 covers the Overview page, Phase 2 covers the Vessel movement page,
Phase 3 covers the Ports and calls page, Phase 4 covers the Voyages and fleet
page, and Phase 5 covers the Daily trends and coverage page. All five pages are
complete.

## Read the data

Use the **serving copy**, never the warehouse while the daemon is running.

Python:

```python
import duckdb

con = duckdb.connect("data/maritime_serving.duckdb", read_only=True)
print(con.execute("SELECT count(*) FROM fact_position_reports").fetchone())
```

Power BI / ODBC: open the file **read-only**, otherwise Power BI's parallel
connections lock each other out.

```text
Driver={DuckDB Driver};Database=<full path>\data\maritime_serving.duckdb;access_mode=READ_ONLY;
```

In Power BI: **Get Data -> ODBC -> DSN `(None)` -> Advanced options**, paste the
connection string, and use **Import** mode. While Power BI holds the file open,
the daemon cannot replace the serving copy, so refresh Power BI instead of
leaving a live connection open.

## Common commands

```bat
:: run the full pipeline
python ingest.py

:: create/upgrade the schema and exit
python ingest.py --init-db

:: transform + publish once (stop the daemon first)
python transform.py --publish

:: rebuild Silver/Gold from all Bronze (stop the daemon first)
python transform.py --full-refresh --publish

:: load or validate reference data (stop the daemon first)
python reference.py --load
python reference.py --check

:: run the offline tests (never touches data/)
python -m unittest discover -s tests -v
```

## Configuration

All settings live in `.env`. The ones you are likely to change:

| Variable | Default | Purpose |
|---|---|---|
| `AISSTREAM_API_KEY` | *required* | aisstream.io key |
| `AIS_DB_PATH` | `data/maritime_prod.duckdb` | warehouse file |
| `AIS_SERVING_MODE` | `both` (`.env.example`) | `duckdb`, `parquet`, `both` or `none` |
| `AIS_TRANSFORM_INTERVAL_SECONDS` | `60` | Gold refresh / publish cadence |
| `DASHBOARD_DB_PATH` | `data/maritime_serving.duckdb` | serving file read by the dashboard |
| `AIS_BOUNDING_BOXES` | Malacca / Singapore Strait | area to subscribe to |
| `AIS_STREAM_OPEN_TIMEOUT_SECONDS` | `60` | WebSocket handshake timeout |

Every other option is documented inline in `.env.example`.

## Troubleshooting

- **`timed out during opening handshake`**: aisstream can be slow. Raise
  `AIS_STREAM_OPEN_TIMEOUT_SECONDS` (for example `90`) and restart.
- **`Cannot open file ... being used by another process`**: the daemon holds
  `maritime_prod.duckdb`. Stop it, or read `maritime_serving.duckdb` instead.
- **Power BI shows blocked queries**: add `access_mode=READ_ONLY` to the ODBC
  connection string (see above).
- **No port calls after a short run**: a call needs at least
  `AIS_MIN_PORT_DWELL_MINUTES` (default 10) of continuous presence, so a
  few-minute test produces none.
- **`Serving file swap failed`** in the log: a dashboard is holding the serving
  file open. Close it and the next cycle republishes.

## Notes

- `.env` contains your API key. It is git-ignored; never commit or share it.
- Data timestamps are UTC. Log timestamps use local time.
- DuckDB is pinned to `1.5.6` in `requirements.txt`.
- Fact keys (`report_id`, `voyage_id`, `activity_id`, `port_call_key`) are
  rebuilt per run; use natural keys when joining across runs.

## More detail

- [`docs/STAR_SCHEMA.md`](docs/STAR_SCHEMA.md): Gold table reference
- [`docs/IMPLEMENTATION_NOTES.md`](docs/IMPLEMENTATION_NOTES.md): design record
- [`docs/ENRICHMENT.md`](docs/ENRICHMENT.md): enrichment phases 1-10
- [`docs/ais_pipeline_specification.md`](docs/ais_pipeline_specification.md): original spec
- [`datasets/README.md`](datasets/README.md): reference data provenance
