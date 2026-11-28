# AIS Maritime Data Enrichment Specification

## 1. Project Overview

This specification defines the enrichment layer for the existing AIS data engineering pipeline.

The current pipeline ingests AIS data from the aistream.io WebSocket API and produces a Gold-layer analytical model containing:

- `dim_vessel`
- `fact_position_reports`
- `fact_voyage_updates`
- `dim_aid_to_navigation` (currently empty because the source stream does not provide AtoN data)

The current model is technically valid, but the analytical value is limited by the relatively small amount of contextual information available directly from the AIS stream.

This enrichment phase will add two external reference datasets:

1. **Upply Global Seaport Open Data**
2. **Marine Regions - Union of World Country Boundaries and EEZs, Version 4**

The objective is not to create additional tables simply to increase the table count.

The objective is to add meaningful context and derive new analytical facts from the existing AIS observations.

The resulting platform should support analysis such as:

- Where are vessels operating?
- Which maritime/country areas have the most vessel traffic?
- Which ports are associated with vessel movements?
- Which vessels arrive at and leave ports?
- How long do vessels remain around ports?
- How much distance do vessels travel?
- How active is each vessel over time?
- Where are AIS signal gaps occurring?
- What are the movement patterns of individual vessels?
- How do vessel movements differ by vessel type and transponder class?

---

# 2. Design Principles

The enrichment implementation must follow these principles.

## 2.1 Do not create artificial tables

A new table must represent a meaningful business or analytical concept.

Do not create dimensions merely because an existing column can be turned into a dimension.

Examples of valid additions:

- Ports
- Maritime areas
- Port calls
- Vessel activity
- Daily vessel activity

Examples of invalid additions:

- A separate dimension containing only `transponder_class`
- A separate dimension containing only `navigational_status_code`
- A separate dimension containing only `destination`
- A separate dimension containing only `position_source`

These are attributes that can remain in existing dimensions/facts unless a genuine reference-data requirement appears.

---

## 2.2 Preserve the atomic AIS observation

`fact_position_reports` remains the lowest-level movement fact.

One accepted AIS position report represents one observation.

External enrichment must not change the grain of this fact.

---

## 2.3 Separate observed data from derived data

Observed AIS fields must remain distinguishable from values calculated by the pipeline.

For example:

- `speed_over_ground` = reported by AIS
- `calculated_speed_knots` = calculated from consecutive positions
- `distance_from_previous_nm` = calculated
- `port_code` = derived through spatial matching
- `maritime_area_id` = derived through spatial matching
- `port_call_id` = derived event

The pipeline must never present derived values as if they were directly reported by the vessel.

---

## 2.4 External datasets are reference data

Upply and Marine Regions are reference/enrichment datasets.

They should not be treated as additional event streams.

Their data should be loaded into internal Silver reference tables and then used to enrich Gold facts.

---

# 3. Target Architecture

The target architecture is:

```text
                    AIS WebSocket
                         |
                         v
                 +----------------+
                 |     Bronze     |
                 | raw_ais_stream |
                 +----------------+
                         |
                         v
                 +----------------+
                 |     Silver     |
                 +----------------+
                    /          \
                   /            \
                  v              v
        AIS normalized       External Reference
        staging tables           datasets
             |                  /       \
             |                 /         \
             |                v           v
             |            Upply      Marine Regions
             |                |           |
             |                v           v
             |             dim_port   dim_maritime_area
             |                  \       /
             |                   \     /
             v                    v   v
        +--------------------------------------+
        |                 Gold                 |
        +--------------------------------------+
        | dim_vessel                           |
        | dim_port                             |
        | dim_maritime_area                    |
        | fact_position_reports                |
        | fact_voyage_updates                  |
        | fact_port_calls                      |
        | fact_vessel_activity                 |
        | fact_daily_vessel_activity           |
        +--------------------------------------+
```

The existing AtoN dimension remains outside the enrichment scope because the current source does not provide AtoN records.

---

# 4. External Dataset 1: Upply Ports

## 4.1 Purpose

Upply provides the port reference data required to connect AIS vessel movements with known seaports.

The dataset contains:

- UN LOCODE
- Port name
- Country
- Zone
- Latitude
- Longitude

Upply describes the dataset as a regularly updated global seaport dataset and provides the data under CC BY 4.0. Attribution must be retained in project documentation and metadata.

Source:

https://opendata.upply.com/seaports

---

## 4.2 Internal Silver Table

Create:

```text
silver_ports
```

Suggested columns:

```text
port_code
port_name
country_code
zone_code
latitude
longitude
source
source_version
loaded_at
```

Where:

- `port_code` = Upply/UN LOCODE
- `port_name` = normalized port name
- `country_code` = ISO-style country code from source
- `zone_code` = Upply zone classification
- `latitude` = decimal latitude
- `longitude` = decimal longitude
- `source` = `upply`
- `source_version` = download/version identifier if available
- `loaded_at` = ingestion timestamp

---

# 5. Gold Port Dimension

Create:

```text
dim_port
```

## Grain

One row per known port.

## Suggested schema

```text
port_key
port_code
port_name
country_code
zone_code
latitude
longitude
source
effective_from
effective_to
is_current
```

### Key design

`port_key` should be an internal surrogate key.

`port_code` should remain the natural/business identifier.

Do not use `port_name` as the key.

---

# 6. Destination Normalization

AIS contains a reported destination field.

This field should not be assumed to always contain a valid UN LOCODE.

Examples may contain:

```text
SGSIN
PEBGA
MYPKG
INNSA
BRRIO
```

but real AIS destination values can also contain:

- free-text port names
- malformed values
- whitespace
- inconsistent casing
- missing values
- non-standard destination strings

Therefore destination matching must be explicit.

## 6.1 Normalization

Create a normalized destination field:

```text
destination_normalized
```

Processing should include:

1. Trim whitespace
2. Convert to uppercase
3. Remove unnecessary formatting characters where safe
4. Validate expected UN LOCODE structure
5. Attempt exact match against `dim_port.port_code`
6. If no exact match exists, retain the original destination and mark it unmatched

Do not silently replace an unmatched destination with a guessed port.

---

# 7. Destination Match Fields

The voyage-related fact may contain:

```text
destination_raw
destination_normalized
destination_port_key
destination_match_status
```

Possible statuses:

```text
MATCHED
UNMATCHED
MISSING
INVALID_FORMAT
```

This makes destination quality measurable.

---

# 8. Spatial Port Detection

Destination information alone does not tell us whether a vessel actually visited a port.

The project should therefore derive port proximity from AIS coordinates.

For every relevant position report, determine whether the vessel is within a configurable radius of a known port.

Example configuration:

```text
PORT_DETECTION_RADIUS_NM = configurable
```

The initial value should be selected experimentally rather than hard-coded into the business logic.

The radius should be stored in configuration.

---

# 9. Port Detection Rules

A position should not automatically become a port call merely because it is close to a port.

The system should first produce a lower-level spatial observation:

```text
port_key
distance_to_port_nm
within_port_radius
```

Then a separate process should infer a port call from a sequence of observations.

This distinction is important.

### Example

A vessel passing 2 km from a port does not necessarily mean that it visited the port.

A vessel that:

1. enters the port radius,
2. remains within the area,
3. slows/stops,
4. eventually leaves the area

is much stronger evidence of a port call.

---

# 10. Fact Port Calls

Create:

```text
fact_port_calls
```

This is the first major new analytical fact.

## Grain

One row represents one inferred vessel visit to one port.

## Suggested schema

```text
port_call_key
mmsi
port_key
arrival_timestamp
departure_timestamp
duration_minutes
arrival_latitude
arrival_longitude
departure_latitude
departure_longitude
minimum_distance_to_port_nm
positions_inside_port
average_speed_knots
maximum_speed_knots
detection_method
confidence_level
created_at
```

---

# 11. Port Call Detection

Port calls should be derived from consecutive AIS observations.

Conceptually:

```text
AIS position
      |
      v
distance to nearest/target port
      |
      v
inside port radius?
      |
      +---- NO ----> outside
      |
     YES
      |
      v
continuous presence
      |
      v
arrival
      |
      v
dwell period
      |
      v
departure
      |
      v
fact_port_calls
```

A port call should require a configurable minimum dwell duration.

Example configuration:

```text
MIN_PORT_DWELL_MINUTES
```

The initial threshold should be configurable and tested against the actual data.

---

# 12. Port Call Confidence

Port-call inference is not directly observed by AIS.

Therefore the model should expose confidence.

Suggested values:

```text
HIGH
MEDIUM
LOW
```

The initial rules can be simple.

For example:

### HIGH

- Vessel remained inside the port radius for the minimum dwell duration
- Multiple AIS observations are available
- Vessel speed indicates stationary/slow behavior during the visit

### MEDIUM

- Vessel remained inside the radius
- Enough observations exist
- Movement pattern is less conclusive

### LOW

- Very few observations
- Short presence
- Weak evidence of an actual port visit

The exact rules should be documented and versioned.

---

# 13. Vessel Movement Derivations

The existing `fact_position_reports` should be enriched with movement metrics.

These values are calculated from consecutive accepted position reports for the same MMSI.

Add:

```text
previous_timestamp_utc
previous_latitude
previous_longitude
elapsed_seconds
distance_from_previous_nm
calculated_speed_knots
speed_difference_knots
course_change_degrees
```

---

# 14. Distance Calculation

Use the Haversine formula or an equivalent geodesic calculation.

For two consecutive coordinates:

```text
(lat1, lon1)
(lat2, lon2)
```

calculate:

```text
distance_from_previous_nm
```

This allows the project to calculate actual movement distance from AIS observations rather than relying exclusively on reported speed.

---

# 15. Calculated Speed

Calculate:

```text
calculated_speed_knots
```

using:

```text
distance / elapsed_time
```

The result should be compared with:

```text
speed_over_ground
```

to identify:

- normal differences
- stale positions
- abnormal jumps
- potentially problematic observations

Add:

```text
speed_difference_knots
```

Do not overwrite the original AIS speed.

---

# 16. AIS Signal Gaps

Calculate:

```text
elapsed_seconds
```

between consecutive reports.

Create a configurable threshold:

```text
AIS_GAP_THRESHOLD_MINUTES
```

Then derive:

```text
is_signal_gap
```

This allows analysis of:

- vessels with unreliable reporting
- geographic areas with sparse coverage
- long periods without observations
- differences between Class A and Class B reporting behavior

---

# 17. Vessel Activity Classification

Create a derived activity state.

Suggested initial states:

```text
STATIONARY
SLOW_MOVEMENT
MOVING
HIGH_SPEED
SIGNAL_GAP
UNKNOWN
```

The thresholds should be configuration-driven.

Example:

```text
stationary <= X knots
slow movement <= Y knots
moving > Y knots
high speed > Z knots
```

Do not hard-code these values directly into transformation logic.

---

# 18. Fact Vessel Activity

Create:

```text
fact_vessel_activity
```

## Grain

One row represents a derived movement/activity segment for one vessel.

This is not an individual AIS observation.

Example:

```text
mmsi
activity_start_timestamp
activity_end_timestamp
activity_state
start_latitude
start_longitude
end_latitude
end_longitude
duration_minutes
distance_nm
average_speed_knots
max_speed_knots
position_count
signal_gap_count
```

This fact allows the project to move from:

> "What did the AIS system report?"

to:

> "What was the vessel doing during this period?"

---

# 19. Daily Vessel Activity

Create:

```text
fact_daily_vessel_activity
```

## Grain

One row per:

```text
vessel + date
```

Suggested metrics:

```text
date_key
mmsi
position_count
distance_traveled_nm
moving_minutes
stationary_minutes
slow_movement_minutes
high_speed_minutes
signal_gap_minutes
port_calls_count
unique_ports_visited
```

This table provides a compact analytical layer for dashboards and aggregations.

It also avoids repeatedly scanning millions of high-frequency position records for common daily metrics.

---

# 20. Maritime Area Enrichment

Use:

**Marine Regions - Marine and land zones, Version 4**

This dataset is the union of world country boundaries and EEZs and was created from Marine Regions EEZ version 12.

Source:

https://www.marineregions.org/downloads.php

The 18.3 MB dataset is sufficient for this project's first maritime spatial enrichment phase.

---

# 21. Important Limitation of Marine Regions Dataset

The project must not describe this dataset as a precise classification of:

```text
territorial sea
contiguous zone
internal waters
EEZ
high seas
```

because the 18.3 MB product is a **union of land boundaries and EEZs**, not a collection of those individual legal maritime zones.

Marine Regions explicitly describes it as a combination of country boundaries and EEZs.

Therefore the project should use a neutral concept:

```text
maritime_area
```

rather than incorrectly calling it:

```text
eez_type
```

---

# 22. Internal Maritime Reference Table

Create:

```text
silver_maritime_areas
```

The exact source columns must be inspected after downloading the dataset.

The pipeline should preserve relevant source identifiers rather than discarding them.

Suggested logical fields:

```text
source_area_id
country_identifier
area_name
geometry
source
source_version
loaded_at
```

The actual physical schema should be based on the downloaded dataset's attributes.

---

# 23. Gold Maritime Area Dimension

Create:

```text
dim_maritime_area
```

## Grain

One row per source maritime area polygon/entity used by the enrichment process.

Suggested logical fields:

```text
maritime_area_key
source_area_id
country_code
area_name
source
source_version
```

Geometry should normally remain in the spatial reference/staging layer if the analytical database does not require storing the full geometry in the Gold serving layer.

The important analytical identifier is:

```text
maritime_area_key
```

---

# 24. Spatial Enrichment of Position Reports

Each accepted position report should optionally receive:

```text
maritime_area_key
```

based on a spatial point-in-polygon operation.

Conceptually:

```text
AIS latitude/longitude
          |
          v
    spatial point
          |
          v
point-in-polygon
          |
          v
maritime area
```

The spatial operation should be performed during the enrichment transformation rather than repeatedly inside dashboard queries.

---

# 25. Spatial Enrichment Quality

The pipeline must account for:

- invalid coordinates
- coordinates outside valid latitude/longitude ranges
- missing coordinates
- geometry boundary precision
- points that do not match an area
- multiple candidate polygons if applicable

A failed spatial match should result in:

```text
maritime_area_key = NULL
```

rather than an invented value.

---

# 26. Position Fact Changes

The target `fact_position_reports` should contain the existing AIS attributes plus selected derived/enrichment attributes.

Conceptually:

```text
fact_position_reports

report_id
mmsi
timestamp_utc

latitude
longitude

speed_over_ground
course_over_ground
true_heading
navigational_status_code

transponder_class
position_source

voyage_id

maritime_area_key

previous_timestamp_utc
elapsed_seconds
distance_from_previous_nm
calculated_speed_knots
speed_difference_knots
course_change_degrees
is_signal_gap

created_at
```

Do not duplicate complete port information into every position record.

Use:

```text
port_key
```

only where the business meaning requires it.

---

# 27. Date Dimension

Create:

```text
dim_date
```

This is justified because the project will perform extensive time-based analytics.

Suggested fields:

```text
date_key
date
year
quarter
month
month_name
week
day_of_month
day_of_week
day_name
is_weekend
```

The date dimension should be generated locally rather than downloaded externally.

---

# 28. Final Gold Model

The target Gold model becomes:

```text
                    dim_date
                       |
                       |
             +---------+---------+
             |                   |
             v                   v

        fact_daily_vessel   fact_position_reports
             activity              |
                                   |
             +---------------------+------------------+
             |                     |                  |
             v                     v                  v
        dim_vessel          dim_maritime_area     dim_port
             |                                      |
             |                                      |
             +------------------+-------------------+
                                |
                                v
                         fact_port_calls

Existing:

dim_vessel
fact_position_reports
fact_voyage_updates

New:

dim_port
dim_maritime_area
dim_date
fact_port_calls
fact_vessel_activity
fact_daily_vessel_activity
```

---

# 29. Relationships

Recommended logical relationships:

```text
dim_vessel.mmsi
    1
    |
    *
fact_position_reports.mmsi
```

```text
dim_vessel.mmsi
    1
    |
    *
fact_voyage_updates.mmsi
```

```text
dim_vessel.mmsi
    1
    |
    *
fact_port_calls.mmsi
```

```text
dim_port.port_key
    1
    |
    *
fact_port_calls.port_key
```

```text
dim_vessel.mmsi
    1
    |
    *
fact_vessel_activity.mmsi
```

```text
dim_vessel.mmsi
    1
    |
    *
fact_daily_vessel_activity.mmsi
```

```text
dim_date.date_key
    1
    |
    *
fact_daily_vessel_activity.date_key
```

Avoid unnecessary many-to-many relationships.

---

# 30. Slowly Changing Dimensions

## dim_vessel

Keep the existing SCD Type 1 approach unless a later requirement requires historical vessel identity.

## dim_port

Treat the external port dataset as reference data.

For the first implementation, Type 1 is sufficient.

If future requirements require historical changes to port metadata, the model can be upgraded to SCD Type 2.

## dim_maritime_area

Treat the Marine Regions version as a versioned reference dataset.

Do not attempt to create historical boundary versions inside the first implementation.

Instead retain:

```text
source_version
```

so the provenance of spatial enrichment remains clear.

---

# 31. Data Quality Requirements

Every enrichment stage must have quality checks.

## Ports

Check:

- duplicate `port_code`
- missing coordinates
- invalid coordinates
- duplicate coordinates where unexpected
- unmatched AIS destinations

## Maritime Areas

Check:

- invalid geometries
- missing source identifiers
- failed spatial joins
- unexpected duplicate identifiers

## Position Enrichment

Check:

- invalid latitude
- invalid longitude
- impossible calculated speeds
- negative elapsed times
- duplicate timestamps for the same vessel
- extremely large movement distances
- signal gaps

## Port Calls

Check:

- departure before arrival
- negative duration
- unrealistic dwell duration
- insufficient position count
- overlapping port calls for the same vessel

---

# 32. Data Lineage

Every external reference dataset must have documented provenance.

At minimum record:

```text
source
source_url
source_version
downloaded_at
processed_at
```

Example:

```text
source = upply
source_url = https://opendata.upply.com/seaports
```

and:

```text
source = marine_regions
source_version = marine_and_land_zones_v4
```

The Marine Regions dataset is licensed under CC BY 4.0, so the project documentation should retain appropriate attribution.

---

# 33. Phase Plan

## Phase 1 - External Dataset Ingestion

### Goal

Bring both external datasets into the project without changing the existing Gold model.

### Tasks

1. Download Upply port dataset.
2. Store the raw source file under external/reference data.
3. Download Marine Regions Marine and Land Zones v4.
4. Store the raw archive.
5. Record source metadata.
6. Inspect schemas.
7. Validate coordinate systems.
8. Validate geometry.
9. Create:
   - `silver_ports`
   - `silver_maritime_areas`

### Deliverable

Two clean Silver reference datasets.

```text
silver_ports
silver_maritime_areas
```

---

# Phase 2 - Port Dimension

### Goal

Create the reusable port reference dimension.

### Tasks

1. Normalize port fields.
2. Validate UN LOCODE format.
3. Generate `port_key`.
4. Create `dim_port`.
5. Add source metadata.
6. Add uniqueness and quality checks.

### Deliverable

```text
dim_port
```

---

# Phase 3 - Maritime Area Dimension

### Goal

Create a Gold reference dimension for spatial enrichment.

### Tasks

1. Identify the source area identifier.
2. Normalize relevant attributes.
3. Generate `maritime_area_key`.
4. Create `dim_maritime_area`.
5. Preserve Marine Regions source/version metadata.
6. Validate spatial coverage.

### Deliverable

```text
dim_maritime_area
```

---

# Phase 4 - Position Movement Enrichment

### Goal

Extract additional movement information from the existing AIS data.

### Tasks

For each MMSI:

1. Order reports by timestamp.
2. Retrieve previous observation.
3. Calculate elapsed time.
4. Calculate distance.
5. Calculate derived speed.
6. Calculate speed difference.
7. Calculate course change.
8. Detect signal gaps.
9. Detect invalid movement observations.
10. Preserve the original AIS measurements.

### Deliverable

Enhanced:

```text
fact_position_reports
```

---

# Phase 5 - Maritime Spatial Enrichment

### Goal

Connect vessel observations to maritime areas.

### Tasks

1. Validate AIS coordinates.
2. Convert coordinates to spatial points.
3. Perform point-in-polygon matching.
4. Assign `maritime_area_key`.
5. Track unmatched observations.
6. Validate spatial join results.

### Deliverable

Position reports enriched with:

```text
maritime_area_key
```

---

# Phase 6 - Vessel Activity Segmentation

### Goal

Transform individual AIS observations into meaningful movement/activity periods.

### Tasks

1. Define configurable activity thresholds.
2. Classify observations.
3. Detect state changes.
4. Group consecutive observations into activity segments.
5. Calculate:
   - duration
   - distance
   - average speed
   - maximum speed
   - position count
6. Handle signal gaps.

### Deliverable

```text
fact_vessel_activity
```

---

# Phase 7 - Port Detection and Port Calls

### Goal

Infer actual vessel visits to ports.

### Tasks

1. Define configurable port radius.
2. Calculate distance from vessel position to candidate ports.
3. Detect port-radius entry.
4. Track continuous presence.
5. Detect arrival.
6. Detect dwell period.
7. Detect departure.
8. Calculate port-call metrics.
9. Assign confidence level.
10. Validate against destination information where available.

### Deliverable

```text
fact_port_calls
```

---

# Phase 8 - Daily Aggregation

### Goal

Create an efficient analytical layer for dashboards.

### Tasks

Aggregate vessel activity by date and vessel.

Calculate:

- position count
- distance traveled
- moving time
- stationary time
- signal gap time
- port calls
- unique ports visited
- maximum speed
- average speed

### Deliverable

```text
fact_daily_vessel_activity
```

and:

```text
dim_date
```

---

# Phase 9 - Data Quality and Testing

### Goal

Make the enrichment pipeline reliable rather than simply functional.

### Tests

## Referential integrity

Verify:

```text
fact_port_calls.port_key
    -> dim_port.port_key
```

```text
fact_position_reports.maritime_area_key
    -> dim_maritime_area.maritime_area_key
```

## Uniqueness

Check:

```text
dim_port.port_code
dim_maritime_area source identifier
fact_port_calls.port_call_key
```

## Temporal integrity

Check:

```text
arrival < departure
previous_timestamp <= timestamp
elapsed_seconds >= 0
```

## Geographic integrity

Check:

```text
-90 <= latitude <= 90
-180 <= longitude <= 180
```

## Movement integrity

Flag:

- impossible speeds
- impossible distances
- negative durations
- extreme coordinate jumps

---

# Phase 10 - Analytical Validation

Before considering the enrichment complete, validate that it actually produces useful results.

The pipeline should answer questions such as:

### Vessel movement

- How far did each vessel travel?
- Which vessels were most active?
- Which vessels were stationary for the longest time?
- Which vessels had the most AIS gaps?

### Maritime traffic

- Which maritime areas had the most observations?
- Which areas had the most unique vessels?
- How does traffic vary by day?

### Ports

- Which ports received the most inferred vessel visits?
- Which vessels visited a specific port?
- What was the average dwell time?
- Which vessels repeatedly visited the same ports?

### Voyages

- What was the reported destination?
- Did the vessel actually appear near that destination?
- How long did it take between inferred port calls?

### Data quality

- How many AIS destinations matched known ports?
- What percentage of positions could be mapped to a maritime area?
- How frequently do reported and calculated speeds differ significantly?

---

# 34. Final Project Value

After these phases, the project should no longer be presented simply as:

> "I collected AIS data and stored it in a star schema."

It becomes:

> **A maritime data engineering platform that ingests real-time AIS data, integrates external geospatial reference data, derives vessel movement behavior, detects port visits, and produces analytical facts for vessel traffic and voyage analysis.**

The important engineering components demonstrated are:

```text
Real-time ingestion
        +
Bronze/Silver/Gold architecture
        +
Data normalization
        +
Reference data integration
        +
Geospatial processing
        +
Point-in-polygon analysis
        +
Distance/geodesic calculations
        +
Event detection
        +
Time-series processing
        +
Fact/dimension modeling
        +
Data quality
        +
Data lineage
        +
Analytical aggregation
```

This is substantially more valuable than adding arbitrary dimensions just to increase the number of tables.

---

# 35. Explicit Scope Boundaries

The following are intentionally **out of scope for the first enrichment version**:

- Weather data
- Fuel prices
- Vessel ownership databases
- Vessel valuation data
- Satellite imagery
- Fishing-zone datasets
- Detailed legal maritime-zone classification
- External historical AIS datasets
- Machine-learning vessel behavior prediction
- Real-time port congestion prediction

These can be considered later only if the existing enriched model demonstrates a genuine need.

---

# 36. Target Deliverables

At the end of the implementation:

### Silver

```text
raw_ais_stream
silver_position_reports
silver_class_b_positions
silver_ship_static
silver_class_b_static
silver_aids_to_navigation

silver_ports
silver_maritime_areas
```

### Gold

```text
dim_vessel
dim_port
dim_maritime_area
dim_date

fact_position_reports
fact_voyage_updates
fact_vessel_activity
fact_port_calls
fact_daily_vessel_activity

dim_aid_to_navigation
```

`dim_aid_to_navigation` may remain empty until the source API provides AtoN data.

The new model should therefore contain **real analytical entities**, not placeholder tables.