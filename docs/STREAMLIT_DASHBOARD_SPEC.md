# Streamlit Dashboard Specification

| Item | Value |
|---|---|
| Version | 1.0 |
| Date | 2026-12-03 |
| Status | Draft for review |
| Owner | Data team |
| Data source | `data/maritime_serving.duckdb` (read-only) |

## 1. Purpose

This document specifies a Streamlit dashboard for the Gold layer of the AIS
maritime pipeline. The dashboard is a read-only analytical client. It does not
change the pipeline, the warehouse, or the serving copy.

The goal is to let a team member answer common operational questions in a few
clicks: which vessels are active, where they move, which ports they visit, how
activity changes over time, and whether the data is complete enough to trust.

## 2. Goals and non-goals

Goals:

- Read the serving copy only.
- Cover every Gold table with at least one useful view.
- Keep the app simple: one Streamlit process, no separate API, no database
  server.
- Make the first useful screen appear in under 3 seconds on the current data.
- Look like a normal internal analytics tool, not a marketing page.

Non-goals:

- Writing to the warehouse or the serving copy.
- Authentication, user accounts, or row-level security.
- Alerts, email, or scheduled reports.
- Machine learning, forecasting, or anomaly detection.
- A custom JavaScript front end.
- Fuzzy destination matching or external geocoding.
- Mobile-first layout.

## 3. Data source and constraints

- The app reads the serving copy at `DASHBOARD_DB_PATH`, default
  `data/maritime_serving.duckdb`, in read-only mode.
- The daemon replaces that file every refresh. The app must not hold a
  connection open between queries.
- Each query opens its own short-lived read-only connection, runs, and closes it
  before returning. Connections are never shared or cached.
- Query results are cached with a 30-second TTL so a page does not re-run the
  same SQL on every Streamlit rerun.
- If the file is missing or locked, the app shows a short message and a retry
  action. It never writes or repairs the file.
- The pipeline writes Parquet files under `data/serving/` as a second output.
  The dashboard does not read them. The DuckDB file is the only dashboard source
  because it is replaced as one atomic file.

Current data profile from the last audited run on 2026-11-28:

| Table | Rows |
|---|---:|
| dim_vessel | 231 |
| dim_port | 14,816 |
| dim_maritime_area | 328 |
| dim_date | 36,890 |
| dim_aid_to_navigation | 0 |
| fact_position_reports | 247 |
| fact_voyage_updates | 46 |
| fact_vessel_activity | 197 |
| fact_port_calls | 0 |
| fact_daily_vessel_activity | 194 |

The dataset covers about 6 minutes on one day and 194 vessels. Many aggregates
will be small, and port calls are empty until the pipeline runs long enough. The
app must handle that state without errors or misleading charts.

## 4. Users and main questions

Primary user: a maritime analyst on the same team.

Main questions:

1. How much data do we have, and how fresh is it?
2. Which vessels are active, and what are they doing?
3. Where are they moving, and how fast?
4. Which ports are used, and for how long?
5. What destinations and ETAs are reported?
6. Is the data complete enough to trust the answer?

## 5. Information architecture

Four pages, one sidebar:

1. Overview
2. Vessel movement
3. Ports and calls
4. Daily trends and coverage

The former Voyages and fleet page was removed because the live feed leaves most
of it empty. Its two populated charts (vessel count by type and vessel length
distribution) now render on the Overview page, and the empty AtoN sections were
dropped.

The sidebar also holds the global date range and a data freshness line. Page
specific filters sit at the top of each page.

## 6. Global behavior

### 6.1 Navigation

- Use a sidebar radio selector, or `st.navigation` if the installed Streamlit
  version supports it.
- Do not nest tabs inside tabs.
- Page titles are short nouns in sentence case.

### 6.2 Filters

- Global date range in the sidebar, defaulting to the full data range.
- Global vessel search in the sidebar, optional. It matches vessel name or MMSI
  and narrows the choices in local vessel pickers and filters vessel-level
  tables. On pages with a local picker, the local selection is the active filter
  for the page's charts; if it falls outside the search, the page resets to the
  first match. If there are no matches, the picker is empty and the page shows
  its empty state. On Overview and Ports, the search filters the vessel data
  directly.
- Each page can add a few local filters, such as port, area, activity state, or
  transponder class.
- Show the active filter values in a caption above the charts.
- Provide a "Reset filters" button.
- The global date range is inclusive of both UTC dates. For timestamp facts,
  use a half-open interval:
  `timestamp >= start_date AND timestamp < end_date + INTERVAL '1 day'`.
  For `dim_date.date`, use `date BETWEEN start_date AND end_date`. A start and
  end of `2026-11-28` therefore covers all timestamps on that date without
  relying on the last microsecond.
- The default range spans the earliest and latest event timestamps across
  positions, voyage updates, and port call arrivals. Ignore an empty fact table
  when computing the default range.
- Each fact uses its own event timestamp: `timestamp_utc` for positions,
  `reported_at` for voyage updates, `arrival_timestamp` for port calls, and
  `dim_date.date` for daily rows. Activity segments are included when they
  overlap the range, not only when they start inside it. Use
  `activity_start_timestamp < end_date + INTERVAL '1 day'` and
  `activity_end_timestamp >= start_date`.
- Port calls are counted on their arrival date, even when the call spans
  midnight or remains open at the end of the range.
- The vessel directory is a reference table. It follows the global vessel search
  and ignores the local vessel picker and the date range. The AtoN section
  ignores the vessel, destination, and date filters.

### 6.3 Refresh and caching

- No automatic page refresh by default.
- A "Refresh data" button clears the cache and reruns the queries.
- Cache DataFrames, never connections.
- Every query opens its own short-lived read-only connection and closes it
  before returning. No connection is shared, reused, or cached.
- TTL: 30 seconds.

### 6.4 Empty and error states

- Empty state: one plain sentence, for example "No port calls in the selected
  period." No illustrations.
- A ratio or percentage with no denominator shows "No data", not 0 percent.
- Missing table: "Table fact_port_calls is not available in the serving copy."
- Missing file: "Serving database not found. Start the pipeline or check
  DASHBOARD_DB_PATH."
- Locked file: "The serving database is being updated. Try again in a moment."
- Never show a stack trace in the UI.

### 6.5 Formatting

- Dates: `YYYY-MM-DD`, times: `HH:MM`, all UTC. Add "UTC" to column headers or
  captions.
- Speeds: one decimal, knots.
- Distances: one decimal, nautical miles.
- Durations: one decimal, minutes, or `H:MM` for long calls.
- Counts: thousands separators.
- Percentages: one decimal.
- Tables: text left aligned, numbers right aligned.

## 7. Page specifications

Each page lists the questions, the visuals, and the source columns. A page should
not exceed six charts plus the tables needed for its main grain. The optional
AtoN block on the voyages page is the only exception. If a chart is not useful
on the current data, it still needs an empty state.

### 7.1 Overview

Questions: how much data, how fresh, which vessels, where.

KPI row:

- Positions
- Active vessels
- Ports with calls
- Total observed distance (nm)
- Port calls
- Active days
- Data freshness (max position timestamp)

Charts:

1. Positions per hour of day (line), totalled across all days in the selected
   range, with positions per day (line) below it.
2. Active vessels per hour of day (line), totalled across all days, with active
   vessels per day (line) below it.
3. Vessel count by transponder class (bar, A, B, and Unknown if present).
4. Observations by maritime area, top 10 (horizontal bar). Exclude positions
   without a maritime area; they are counted in coverage.
5. Latest position per vessel on a map (scatter).
6. Port calls per hour of day (bar), totalled across all days, with port calls
   per day (bar) below it. Empty state if zero.

Source: `fact_position_reports`, `dim_vessel`, `dim_maritime_area`,
`dim_date`, `fact_port_calls`, `fact_daily_vessel_activity`.

Empty state: if there are no positions, show "No position data in the selected
period." Keep the KPI row at zero and let each chart show its empty state.

### 7.2 Vessel movement

Questions: where did a vessel go, how fast, did it have gaps.

Filters: vessel selector by name or MMSI (narrowed by the sidebar vessel
search), date range, transponder class.

KPI row for the selected vessel:

- Positions
- Observed distance
- Average reported speed
- Maximum reported speed
- Signal gaps
- Invalid movements

Charts:

1. Track map for the selected vessel, ordered by timestamp (path layer).
2. Speed over time for the selected vessel (line).
3. Activity timeline for the selected vessel (Gantt style bar using
   `activity_start_timestamp`, `activity_end_timestamp`, and `activity_state`).
4. Fleet speed distribution (histogram).
5. Calculated speed versus reported speed for the fleet (scatter, with a
   reference line).
6. Activity time by state for the fleet (bar), using `duration_minutes` grouped
   by `activity_state`. Source `fact_vessel_activity`.

Table: position rows for the selected vessel with timestamp, latitude,
longitude, speed, course, distance from previous, and the `is_signal_gap` and
`is_invalid_movement` flags.

Movement quality table for the selected vessel (one row):

- Positions
- Median speed difference (calculated minus reported, knots)
- 95th percentile absolute speed difference (knots)
- Positions with an absolute speed difference above 5 knots
- Signal gaps
- Invalid movements

Use `speed_difference_knots`, `is_signal_gap`, and
`is_invalid_movement`. This is a summary table, not another chart.

Empty state: the selected vessel has no positions, or the fleet has no data.

A vessel with one position is not an empty state. The track map shows a single
marker, the speed chart shows a single point, and the activity timeline shows a
minimum-width segment with duration 0.0 minutes. The fleet calculated versus
reported speed chart needs at least two positions in the fleet and is not tied
to the selected vessel. The position table leaves distance from previous blank
for the first row.

The vessel selector applies to the KPI row, charts 1, 2, and 3, the position
table, and the movement quality table. Charts 4, 5, and 6 are fleet views and
follow the global vessel search and the transponder class filter.

### 7.3 Ports and calls

Questions: which ports are used, how long do vessels stay, how confident is the
detection.

Filters: country, port, date range, confidence level. The global vessel search
also applies to the call KPIs, charts, and tables.

KPI row:

- Port calls
- Unique vessels with calls
- Unique ports with calls
- Median dwell for closed calls
- Open calls
- Calls with a destination match

Charts:

1. Ports on a map, size by call count (scatter). Empty state if zero calls.
2. Top 10 ports by calls (horizontal bar).
3. Top 10 ports by median dwell, closed calls only (horizontal bar).
4. Calls per hour of day (bar), totalled across all days, with calls per day
   (bar) below it.
5. Confidence level distribution (bar).
6. Destination match status distribution (bar).

Table: port call rows with vessel, port, arrival, departure, duration, inside
positions, confidence, open flag, and match status. Hide `port_call_key`.

Repeat visits and turnaround table (vessel and port, when calls exist):

- Vessel, port, call count, first arrival, last arrival, median days between
  arrivals.
- Median hours between calls: departure of one closed call to arrival of the
  next call at the same port for the same vessel. Only pairs where the earlier
  call is closed are used. Ignore negative gaps, which indicate overlapping
  calls.
- Open calls count as visits but are excluded from the between-call gap.

Hide `port_key` and `port_call_key`. Empty state: "No repeat visits in the
selected period."

Port directory section: searchable table of `dim_port` with code, name, country,
and coordinates. This works even when there are no calls. It is current
reference data and ignores the date range, the call filters, and the global
vessel search.

### 7.4 Voyages and fleet (removed)

> This page was removed because voyage updates, destinations, ETAs, draughts,
> and AtoN are usually empty in the live feed. The vessel count by type and
> vessel length distribution charts moved to the Overview page.

Questions: what destinations are reported, what ETAs are coming, what vessels
exist.

Filters: vessel (narrowed by the sidebar vessel search), destination text, date
range.

KPI row:

- Voyage updates
- Unique vessels with updates
- Updates with a destination
- Updates with a resolved ETA
- Updates with a draught
- Vessels with a dimension row

The ETA KPI counts rows where `eta_resolved_at` is not null. The draught KPI
counts rows where `draught_meters` is not null. "Updates with a destination"
counts non-null, non-empty `destination` values. "Vessels with a dimension row"
counts every MMSI in `dim_vessel`, even when some static fields are null. It is
not a completeness measure. It follows the global vessel search and ignores the
local vessel picker, the date filter, and the destination filter. Name coverage
is shown on the coverage page. The vessel directory reads the denormalised
latest values from `dim_vessel` (`destination`, `eta_resolved_at`,
`draught_meters`, `voyage_updated_at`).

The vessel filter applies to the voyage-update KPIs, the destination chart, the
ETA chart, the voyage timeline, and the voyage table. It does not apply to
"Vessels with a dimension row". The vessel type and length charts are fleet
charts and follow the global vessel search only.

Charts:

1. Top 10 destinations by update count (horizontal bar). Exclude null and empty.
2. Resolved ETA in the 7 days after the latest `reported_at` in the filtered
   data (bar by day). Label "resolved ETA". This keeps a historical dataset
   useful instead of anchoring the window to today.
3. Draught distribution (histogram).
4. Voyage timeline for the selected vessel: destination and draught over
   `reported_at` (step line or table).
5. Vessel count by type code, mapped to readable labels (bar).
6. Vessel length distribution (histogram).

Tables:

- Voyage update rows with vessel, reported time, destination, ETA, draught.
- Vessel directory with MMSI, name, call sign, IMO, type, length, width, latest
  destination, latest ETA, latest draught, and updated time.

AtoN section: if `dim_aid_to_navigation` has rows, show a map and a type
distribution using `aton_type_code`. Show the raw code when no label exists.
Otherwise show "No AtoN data in this run." This is expected because the feed
does not currently relay message type 21.

Empty state for the voyage charts: "No voyage updates in the selected period."
The vessel directory and fleet charts still render from `dim_vessel`.

### 7.5 Daily trends and coverage

Questions: how does activity change by day, and how complete is the data.

Filters: date range, vessel (narrowed by the sidebar vessel search).

The date and vessel filters apply to the daily charts and KPIs. The coverage
table and the transponder class comparison table show the full serving copy and
ignore both filters.

KPI row:

- Active vessel-days
- Total distance (daily sum)
- Total activity minutes
- Total signal gap minutes
- Average reported speed
- Port calls

Charts:

1. Active vessels per hour of day (line), totalled across all days, with active
   vessels per day (line) below it.
2. Distance per hour of day (line), totalled across all days, with distance per
   day (line) below it.
3. Activity minutes per hour of day by movement type, then the per-day version
   below it, stacked (area or bar). The daily view uses `moving_minutes`,
   `stationary_minutes`, `slow_movement_minutes`, and `high_speed_minutes`.
   The hourly view prorates `fact_vessel_activity` segments into hour buckets
   and totals the same hour across all days. Do not group the daily table by
   `activity_state`; that column belongs to `fact_vessel_activity`.
4. Port calls per hour of day (bar), totalled across all days, with port calls
   per day (bar) below it.
5. Signal gap minutes per hour of day (line), with the per-day version below
   it.
6. Top 10 vessels by distance (horizontal bar).

Use `dim_date` for joins and labels only. Do not render the full calendar as a
table.

Empty state for the daily charts: "No daily activity in the selected period."
The coverage table still renders.

Coverage section table:

- Row counts for all ten Gold tables.
- Position date range.
- Positions with and without a maritime area (count and share).
- Positions inside and outside any port radius (count and share).
- Positions with and without a reported speed (count and share).
- Vessels with and without a name among position MMSIs (count and share).
- Voyage updates with and without a resolved ETA (count and share).
- Port calls with and without a destination match (count and share).
- Non-9-digit MMSI count.
- Max position timestamp and max `dim_vessel.updated_at`.

The "without" rows are coverage indicators, not errors. Define "outside any port
radius" as `within_port_radius` false or null, "without a destination match" as
`destination_match_status` not `MATCHED` including null, and "without a name" as
`vessel_name` null or empty.

Transponder class comparison table:

- Class (A, B, or Unknown when `transponder_class` is null)
- Positions
- Distinct vessels
- Average reported speed (knots)
- Average calculated speed (knots)
- Signal gaps
- Invalid movements

Group `fact_position_reports` by `transponder_class`. This table uses existing
columns only. A vessel that appears in both classes is counted in both rows. If
there are no positions, show "No position data for a class comparison."

## 8. Visual and UI rules

The app must look like an internal tool, not a generated landing page.

Palette:

- Background: white or `#F7F8FA`.
- Text: `#1F2933`.
- Accent: one color, `#1F5A6E` (deep teal). Use it for the primary series and
  selected states.
- Secondary: neutral gray `#8A94A6`.
- Chart categories: a maximum of five colors, colorblind safe. Do not use
  purple, neon, or gradients.

Typography and layout:

- Use the default Streamlit sans-serif font.
- Page title is `st.title`, section headings are `st.subheader`.
- Keep a 12-column feel with `st.columns`, but do not center everything.
- No hero banners, no large rounded cards, no glass effects, no drop shadows
  beyond the Streamlit default.
- No emoji in headings, buttons, metrics, or table cells.
- No em dashes in any UI text. Use commas or periods.
- No marketing words such as "seamless", "powerful", "unlock", "leverage",
  "delve", or "cutting edge".
- Labels are sentence case, for example "Positions per day", not "Positions Per
  Day".
- One accent color is enough. Do not color every metric differently.

Charts:

- Always label axes and units.
- Use UTC in time axes.
- Sort bar charts by value, not alphabetically.
- Show a value label on small bar charts when it fits.
- Use a horizontal bar for long category names.
- Avoid pie charts except for a two-category split such as transponder class.
- Keep gridlines light.

Tables:

- Use `st.dataframe` with explicit column order and number formats.
- Hide surrogate keys: `report_id`, `voyage_id`, `activity_id`,
  `port_call_key`, `port_key`, `maritime_area_key`, and `date_key`.
- Use MMSI, vessel name, port code, and timestamps as the visible keys.
- Paginate or limit large tables. The current data is small, but the code
  should not assume that.

## 9. Technical design

### 9.1 App structure

```
dashboard/
  app.py              # entry point, sidebar, page dispatch
  data.py             # read-only query helpers and cached loaders
  theme.py            # palette, formatters, small UI helpers
  views/
    overview.py
    movement.py
    ports.py
    voyages.py
    daily.py
.streamlit/
  config.toml         # light theme and accent color
```

Keep each view as a `render()` function. Do not add a service layer, a REST API,
or a second database.

### 9.2 Dependencies

Add only:

- `streamlit`
- `pandas` (already a Streamlit dependency)
- `altair` (bundled with Streamlit)
- `pydeck` (bundled with Streamlit)
- `duckdb` (already pinned)

Do not add Plotly, Dash, FastAPI, or a front-end framework.

### 9.3 Query layer

- `data.py` exposes `query_df(sql, params=None)`.
- Each call opens `duckdb.connect(path, read_only=True)`, runs the query, and
  closes the connection.
- Wrap the call in `st.cache_data(ttl=30)` at the page level or on named loader
  functions. Never cache the connection.
- Catch `duckdb.IOException` and `duckdb.CatalogException` and return a friendly
  error object.
- Apply the date filter as the half-open interval from section 6.2, not as a
  `23:59:59.999999` literal.
- Read the path from `DASHBOARD_DB_PATH`, default
  `data/maritime_serving.duckdb`.

### 9.4 Theme

`.streamlit/config.toml`:

```toml
[theme]
base = "light"
primaryColor = "#1F5A6E"
backgroundColor = "#FFFFFF"
secondaryBackgroundColor = "#F2F4F7"
textColor = "#1F2933"
font = "sans serif"
```

No custom CSS unless a small rule is needed to tighten spacing. Prefer built-in
Streamlit layout.

### 9.5 Performance

- Cache every query result used more than once per page.
- Cap map data at 5,000 rows. For the latest-position map, return one row per
  vessel and apply `ORDER BY timestamp_utc DESC LIMIT 5000` as a safety limit.
  For a vessel track, return the last 5,000 positions in timestamp order.
- When the serving copy grows, filter positions by the selected date range and,
  where the page allows it, by maritime area, port, or the map viewport bounds
  (latitude and longitude) before rendering. Do not load the full position table
  into a map.
- Do not run a full-table scan on every widget change. Put filters in the SQL
  and cache by the filter values.
- Target: first page under 3 seconds on the current data.

## 10. Implementation phases

Each phase can be built and reviewed on its own. Phase 1 is the only shared
foundation. Phases 2 to 5 depend on Phase 1 but not on each other.

### Phase 1: Foundation and Overview

Scope:

- App skeleton, theme, sidebar, page dispatch.
- `data.py` with read-only query helper, caching, and error handling.
- Overview page with the KPI row, all six charts from section 7.1, and
  freshness.
- Empty and missing file states.

Deliverables:

- `streamlit run dashboard/app.py` starts.
- Overview reads the serving copy and shows the current profile.
- No writes and no connection reuse.

Acceptance:

- Starts with the serving DB present.
- Shows a clear message when the DB is missing or locked.
- First load under 3 seconds on the current 247-row dataset.
- Date filter changes the charts.

Out of scope: the other four pages.

### Phase 2: Vessel movement and activity

Scope:

- Vessel selector.
- Track map, speed over time, and activity timeline.
- Fleet speed distribution, fleet calculated versus reported speed, and activity
  time by state.
- Signal gaps, invalid movements, speed difference summary, and the position
  table.

Acceptance:

- A vessel with positions renders all charts.
- A vessel without positions shows an empty state.
- Track is ordered by timestamp.
- Movement quality table renders for a vessel with positions and shows zero
  counts when no gaps or invalid movements exist.
- No surrogate keys are visible.

Depends on: Phase 1.

### Phase 3: Ports and calls

Scope:

- Port directory and map.
- Call KPIs, calls per day, top ports, dwell, confidence, and destination match.
- Call table, repeat visits, and turnaround between calls.

Acceptance:

- Empty state when `fact_port_calls` has no rows.
- Dwell uses closed calls only. Open calls are counted separately.
- Repeat visits and turnaround render only when calls exist and show an empty
  state otherwise.
- Port map uses `dim_port` coordinates.

Depends on: Phase 1.

### Phase 4: Voyages and fleet (removed)

> Removed from the dashboard. The vessel type and length charts live on the
> Overview page; the voyage and AtoN sections were dropped.

Scope:

- Voyage update KPIs, destination frequency, resolved ETA, and draught.
- Vessel voyage timeline.
- Vessel directory and type mapping.
- AtoN empty state.

Acceptance:

- Raw destination text is shown as received.
- ETA is labeled "resolved ETA".
- Voyage charts show an empty state when there are no updates.
- AtoN shows an empty state when the table is empty.

Depends on: Phase 1.

### Phase 5: Daily trends, coverage, and polish

Scope:

- Daily trends page.
- Coverage page, including the transponder class comparison table.
- Formatting audit across all pages.
- Final UI review against section 8.
- README run instructions.

Acceptance:

- All ten Gold tables appear in at least one view.
- Coverage includes the transponder class comparison table.
- Daily charts show an empty state when there are no rows.
- No em dashes and no emoji in UI text.
- No uncaught exception on an empty or partial database.
- Theme and number formats are consistent.

Depends on: Phases 1 to 4.

## 11. Acceptance criteria for the full dashboard

- Runs with `streamlit run dashboard/app.py`.
- Reads only the configured serving copy, default
  `data/maritime_serving.duckdb`.
- Never writes to `data/`.
- Covers every Gold table.
- Handles missing tables, missing file, locked file, and empty results.
- Uses UTC labels.
- Hides run-scoped surrogate keys.
- Has no em dashes and no emoji in the UI.
- Has a consistent light theme with one accent color.
- Page load under 3 seconds on the current data.

## 12. Risks and assumptions

- The current data is small. Charts must handle low volume.
- Port calls are empty until the pipeline runs long enough. The dwell threshold
  is `AIS_MIN_PORT_DWELL_MINUTES`, default 10 minutes.
- The serving file is replaced every refresh. The app must not hold it open.
- AIS destination text is free form. The app shows it as received.
- ETA has no year in the source. The Gold column is a resolved estimate.
- Some MMSIs are malformed in the source. The app shows them and reports a
  coverage count.
- AtoN is empty because the feed does not relay type 21.
- The app is local. Deployment, authentication, and scheduling are out of scope.

## 13. Review of this spec

This section records the problems found during review and how the spec
addresses them.

1. Data volume is too small for many charts.
   Response: every page defines an empty state. Phase 1 must be tested with the
   current 247 rows and with a small seeded fixture.

2. Port calls are zero in short runs.
   Response: the ports page is still useful through the port directory. Call
   charts show an empty state. The spec does not treat zero calls as an error.

3. The serving file is replaced every 60 seconds.
   Response: short-lived read-only connections, cached DataFrames, no cached
   connections, and a retry message on a lock.

4. Global filters can hide data and confuse users.
   Response: global filters are limited to date and vessel. Local filters are
   visible on the page. A reset button is required.

5. UTC versus local time is ambiguous.
   Response: all times are labeled UTC. A local time toggle is out of scope.

6. Surrogate keys are rebuilt on every run.
   Response: keys are hidden. Tables use MMSI, names, and timestamps.

7. Malformed MMSIs exist in the source.
   Response: show them as received and add a non-9-digit MMSI count to coverage.
   Do not drop rows silently.

8. ETA year is inferred.
   Response: label the column "resolved ETA" and do not present it as exact.

9. The AtoN table is empty.
   Response: an explicit empty state explains why.

10. The first draft had too many charts per page.
    Response: cap each page at six charts plus the tables for its main grain,
    and move secondary questions to later phases. The optional AtoN block is
    the only exception.

11. Map rendering can be slow or misleading with tracks.
    Response: use a scatter for latest positions and a path layer for one
    selected vessel. Cap points.

12. Metrics can be defined in more than one way.
    Response: section 14 fixes the formulas and denominators.

13. The app could accidentally block the daemon.
    Response: no long-lived connections. The file is opened per query and
    closed immediately.

14. "Professional" is subjective.
    Response: section 8 gives concrete rules for color, type, layout, labels,
    charts, and tables.

15. The scope can grow into alerting, auth, and forecasting.
    Response: section 2 lists these as non-goals.

16. The Overview listed six charts, but Phase 1 said four.
    Response: Phase 1 now builds all six Overview charts.

17. Date filters and vessel counts were open to interpretation across pages.
    Response: section 6.2 fixes the UTC date semantics and section 14 defines
    position-based counts, daily rows, and arrival-date port calls.

18. The voyage KPIs were not tied to columns.
    Response: section 7.4 names `eta_resolved_at` and `draught_meters`.

19. The spec lacked compact quality views.
    Response: sections 7.2, 7.3, and 7.5 add movement quality, repeat visits and
    turnaround, unmatched coverage rows, and a transponder class comparison
    table.

20. "Next 7 days" for ETA was anchored to today, which is empty on a historical
    dataset.
    Response: section 7.4 anchors the window to the latest `reported_at` in the
    filtered data.

21. The global vessel search and local vessel pickers could conflict.
    Response: section 6.2 defines the global search as a pre-filter on local
    picker choices; the local selection remains the active filter.

22. A 23:59:59.999999 end bound could miss the last microsecond.
    Response: section 6.2 uses a half-open interval with an exclusive upper
    bound.

23. A vessel with one position is not empty but can look blank.
    Response: section 7.2 defines the single-marker, single-point, and
    minimum-width segment behavior.

24. "Vessels with static data" was ambiguous.
    Response: renamed to "Vessels with a dimension row" and documented that it
    is not a completeness measure.

25. The daily activity chart could be grouped by the wrong column.
    Response: section 7.5 ties the chart to the four daily movement-minute
    columns.

26. The Ports page ignored the global vessel search that section 6.2 said
    applied to it.
    Response: section 7.3 applies the global search to the call views and
    exempts the port directory.

27. The Movement page did not say whether the vessel selector affects the
    fleet charts.
    Response: section 7.2 scopes the selector to the vessel views and leaves
    charts 4, 5, and 6 as fleet views.

28. The database path variable had two names.
    Response: section 6.4 now uses `DASHBOARD_DB_PATH`, matching sections 3 and
    9.3.

29. Chart 5 on the Movement page had no stated scope.
    Response: section 7.2 makes chart 5 a fleet view alongside charts 4 and 6,
    so a selected vessel with one position does not empty it.

## 14. Metric definitions

Date filters follow section 6.2. Counts are computed after the active filters
are applied, except where a metric says it ignores them.

- Positions: `count(*)` in `fact_position_reports`.
- Positions per day: `sum(position_count)` in `fact_daily_vessel_activity`
  grouped by `date_key`, or `count(*)` per UTC date from positions. The two
  match when the daily table is current.
- Active vessels: `count(distinct mmsi)` in `fact_position_reports`. This is the
  Overview count and it is not the same as active vessel-days.
- Active days: `count(distinct date(timestamp_utc))` in
  `fact_position_reports`.
- Active vessel-days: `count(*)` in `fact_daily_vessel_activity`. A row exists
  only for a vessel-day with at least one position.
- Active vessels per day: `count(*)` in `fact_daily_vessel_activity` grouped by
  `date_key`, or the same distinct MMSI count per UTC date from positions. The
  daily table is the preferred source because it is the compact layer. Do not
  sum the daily counts to reproduce the Overview active vessels count.
- Observed distance: `sum(distance_from_previous_nm)` in
  `fact_position_reports`. The first position of each vessel has no previous
  point, so this is a lower bound. This sum includes cross-midnight legs. A
  vessel with one position contributes 0.0 nm.
- Distance per day: `sum(distance_traveled_nm)` in
  `fact_daily_vessel_activity`. The daily value excludes the cross-midnight leg
  into the day's first observation, so the daily total can be lower than
  observed distance. The two are not expected to match.
- Average reported speed: `avg(speed_over_ground)` where not null.
- Average speed on the daily page: the same position-level formula. Do not
  average daily averages.
- Maximum reported speed: `max(speed_over_ground)` where not null.
- Speed difference: `calculated_speed_knots - speed_over_ground`. Positive means
  the calculated speed is higher.
- Median speed difference: `median(speed_difference_knots)` where not null.
- 95th percentile absolute speed difference:
  `quantile_cont(abs(speed_difference_knots), 0.95)` where not null.
- Speed difference above 5 knots: `count(*)` where
  `abs(speed_difference_knots) > 5`.
- Signal gaps: `count(*)` where `is_signal_gap` is true.
- Invalid movements: `count(*)` where `is_invalid_movement` is true.
- Vessel count by transponder class: `count(distinct mmsi)` in
  `fact_position_reports` grouped by `transponder_class`. A vessel that appears
  in both classes is counted in both groups.
- Port calls: `count(*)` in `fact_port_calls`, filtered by
  `arrival_timestamp`.
- Unique vessels with calls: `count(distinct mmsi)` in `fact_port_calls`.
- Unique ports with calls: `count(distinct port_key)` in `fact_port_calls`.
- Median dwell: `median(duration_minutes)` in `fact_port_calls` where
  `is_open` is false.
- Open calls: `count(*)` where `is_open` is true.
- Destination match: `count(*)` where `destination_match_status = 'MATCHED'`.
- Repeat visits: `count(*)` in `fact_port_calls` grouped by `mmsi` and
  `port_key`.
- Median days between arrivals: for the same `mmsi` and `port_key`, order calls
  by `arrival_timestamp` and take the median difference in days between
  consecutive arrivals. Include open calls because arrival is observed.
- Median hours between calls: for the same `mmsi` and `port_key`, order calls by
  `arrival_timestamp`. Use `departure_timestamp` of a closed call and
  `arrival_timestamp` of the next call. Exclude pairs where the earlier call is
  open or the gap is negative.
- Voyage updates: `count(*)` in `fact_voyage_updates`.
- Unique vessels with updates: `count(distinct mmsi)` in
  `fact_voyage_updates`.
- Updates with a destination: `count(*)` where `destination` is not null and
  not empty.
- Updates with a resolved ETA: `count(*)` where `eta_resolved_at` is not null.
- ETA window: the 7 days starting at the latest `reported_at` in the filtered
  `fact_voyage_updates`, not the current date.
- Updates with a draught: `count(*)` where `draught_meters` is not null.
- Vessels with a dimension row: `count(*)` in `dim_vessel`. This counts every
  MMSI with a row, even if some static fields are null. It is not a measure of
  complete static data or a non-empty name. It follows the global vessel search
  and ignores the local vessel picker, the date filter, and the destination
  filter.
- Activity minutes: `sum` of `moving_minutes`, `stationary_minutes`,
  `slow_movement_minutes`, and `high_speed_minutes`. SIGNAL_GAP and UNKNOWN
  segments are not included. The daily table has no `activity_state` column; use
  these four columns. The movement page uses overlapping segments for the
  timeline; the daily page uses the prorated daily columns.
- Signal gap minutes: `sum(signal_gap_minutes)` in
  `fact_daily_vessel_activity`.

The coverage metrics below use the full serving copy and ignore the date and
vessel filters.

- Maritime area coverage: positions with `maritime_area_key` not null divided by
  all positions.
- Port radius coverage: positions with `within_port_radius` true divided by all
  positions.
- Name coverage: distinct position MMSIs with a non-null and non-empty
  `dim_vessel.vessel_name` divided by all distinct position MMSIs.
- Data freshness: `max(timestamp_utc)` in `fact_position_reports`.
- Non-9-digit MMSI count: distinct MMSIs in `dim_vessel` that do not match
  `^[0-9]{9}$`.
- Transponder class comparison: group `fact_position_reports` by
  `transponder_class`. Positions are `count(*)`, vessels are
  `count(distinct mmsi)`, average reported speed uses the formula above, average
  calculated speed uses `avg(calculated_speed_knots)` where not null, and gaps
  and invalid movements use their flags.

## 15. Appendix: code mappings

AIS vessel type, common ranges:

| Code | Label |
|---|---|
| 30 | Fishing |
| 31, 32 | Towing |
| 33 | Dredging |
| 34 | Diving |
| 35 | Military |
| 36 | Sailing |
| 37 | Pleasure craft |
| 40 to 49 | High speed craft |
| 50 | Pilot |
| 51 | Search and rescue |
| 52 | Tug |
| 53 | Port tender |
| 54 | Anti-pollution |
| 55 | Law enforcement |
| 58 | Medical |
| 60 to 69 | Passenger |
| 70 to 79 | Cargo |
| 80 to 89 | Tanker |
| 90 to 99 | Other |

Navigational status, common values:

| Code | Label |
|---|---|
| 0 | Under way using engine |
| 1 | At anchor |
| 2 | Not under command |
| 3 | Restricted maneuverability |
| 4 | Constrained by draught |
| 5 | Moored |
| 6 | Aground |
| 7 | Fishing |
| 8 | Under way sailing |
| 14 | AIS-SART |
| 15 | Undefined |

Unknown codes show the number.

## 16. Resolved questions

These were decided during the review.

1. The dashboard ships as a local Streamlit app only. There is no hosted demo.
2. The team will run the pipeline longer to populate port calls before the first
   review. The 10-minute dwell default stays unchanged.
3. The pipeline keeps both serving outputs, DuckDB and Parquet. The dashboard
   reads only the DuckDB serving file and has no Parquet fallback.
