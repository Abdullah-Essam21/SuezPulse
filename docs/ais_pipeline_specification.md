# Project Specification: Real-Time Maritime AIS Data Pipeline & Dashboard Backend

## 1. Executive Summary

This document outlines the technical specification for a 24/7 data pipeline that ingests global maritime Automatic Identification System (AIS) telemetry from aisstream.io via WebSockets, persists raw records reliably into a local DuckDB database, and transforms the data into an analytical Star Schema optimized for maritime dashboards.

## 2. System Architecture

The pipeline follows a Medallion Architecture adapted for local analytical workloads:

1. **Ingestion Layer (Bronze):** An asynchronous Python daemon (asyncio) that maintains a resilient WebSocket connection, implements exponential backoff, and bulk-appends raw JSON payloads to DuckDB.
2. **Transformation Layer (Silver):** Scheduled or event-driven SQL scripts that parse JSON blobs into structured operational tables.
3. **Serving Layer (Gold):** A refined Star Schema providing sub-second query performance for downstream visualization tools (e.g., Streamlit, Grafana, or Jupyter).

## 3. Component Specifications

### 3.1 Ingestion Daemon (`ingest.py`)

- **Protocol:** Secure WebSocket (WSS) with permessage-deflate compression enabled.
- **Resilience:** Infinite `while True` loop with exponential backoff (starting at 2s up to 60s max jittered delay) on connection drops.
- **Subscription Contract:** Must transmit a valid JSON subscription payload containing API keys and geographic bounding boxes within 3 seconds of connection establishment.
- **Batching Mechanism:** In-memory batch buffer of 250 messages or a 5-second time window (whichever comes first) to prevent row-by-row insert overhead.

### 3.2 Storage Engine (DuckDB)

- **Database File:** Local file storage (`data/maritime_prod.duckdb`).
- **Concurrency Management:**
  - Ingestion script maintains exclusive write access via short-lived batch transactions.
  - Dashboards and analytical queries must connect using read-only mode (`duckdb.connect('data/maritime_prod.duckdb', read_only=True)`) to prevent file-locking contention.

    > **Implementation note (verified during the build):** this is *not* achievable while the daemon runs. DuckDB takes an exclusive lock on the database **file**, so a second process fails even with `read_only=True`. The delivered pipeline therefore publishes the Gold layer to a separate, writer-free artifact (`data/maritime_serving.duckdb`) that dashboards open instead. See `docs/IMPLEMENTATION_NOTES.md` §7.

## 4. Database Schema Design

### Bronze Layer: Raw Landing Table

```sql
CREATE TABLE IF NOT EXISTS raw_ais_stream (
    received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    message_type VARCHAR,
    raw_json JSON
);
```

### Gold Layer: Star Schema

```sql
-- Vessel Dimension (Slowly Changing Dimensions based on MMSI)
CREATE TABLE IF NOT EXISTS dim_vessel (
    mmsi VARCHAR PRIMARY KEY,
    imo INTEGER,
    vessel_name VARCHAR,
    call_sign VARCHAR,
    vessel_type_code INTEGER,
    length_meters FLOAT,
    width_meters FLOAT,
    updated_at TIMESTAMP
);

-- Position Reports Fact Table (High-Frequency Time Series)
CREATE TABLE IF NOT EXISTS fact_position_reports (
    report_id BIGINT,
    mmsi VARCHAR,
    timestamp_utc TIMESTAMP,
    latitude DOUBLE,
    longitude DOUBLE,
    speed_over_ground FLOAT,
    course_over_ground FLOAT,
    true_heading INTEGER,
    navigational_status_code INTEGER,
    FOREIGN KEY (mmsi) REFERENCES dim_vessel(mmsi)
);
```

> **Delivered schema note:** the implementation extends this base schema with
> Class B positions, voyage updates, AtoN, and `transponder_class` /
> `position_source` columns. `STAR_SCHEMA.md` is the authoritative reference for
> the four delivered Gold tables.

## 5. Error Handling & Monitoring

- **Dropped Connections:** Logged with timestamps; automatic trigger of backoff reconnect sequence.
- **Malformed JSON:** Caught at the parser level, written to a `dead_letter_queue` table or error log without halting the main ingestion loop.
- **Disk Space Management:** DuckDB columnar compression handles high volume, but older raw records in the bronze layer can be partitioned or pruned on a rolling 30-day window if local storage constraints arise. If pruning is added, the transform's watermark clamp (it never moves backwards) keeps the incremental load correct.

---

# NSSM Configuration & Windows Settings Reference

## 1. NSSM Commands (Run Command Prompt as Administrator)

- **Install service:**

  ```bat
  nssm.exe install AISStreamPipeline "C:\Path\To\Python\python.exe" "C:\Path\To\Your\ingest.py"
  ```

- **In the GUI popup window:**
  - **Path:** `C:\Path\To\Python\python.exe`
  - **Startup directory:** `C:\Path\To\Your\ProjectFolder\`
  - **Arguments:** `ingest.py`
  - Click **"Install service"**

- **Start service:**

  ```bat
  nssm.exe start AISStreamPipeline
  ```

- **Check status:**

  ```bat
  nssm.exe status AISStreamPipeline
  ```

- **Stop service:**

  ```bat
  nssm.exe stop AISStreamPipeline
  ```

- **Remove service:**

  ```bat
  nssm.exe remove AISStreamPipeline
  ```

## 2. Windows Laptop Settings (Keep Running With Lid Closed)

- Open **Control Panel → Hardware and Sound → Power Options → "Choose what closing the lid does"**.
- Set **"When I close the lid:"** (Plugged in) to **"Do nothing"**.
- Ensure Power & Sleep settings are configured never to sleep when plugged in.
- Keep the laptop in a well-ventilated area.
