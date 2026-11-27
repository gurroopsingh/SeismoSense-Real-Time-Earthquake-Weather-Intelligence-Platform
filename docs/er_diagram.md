# SeismoSense — ER Diagram (3NF Relational Schema)

## Entity Relationship Diagram

The SeismoSense relational schema is in **Third Normal Form (3NF)**:
- No partial dependencies (all non-key columns depend on the full primary key)
- No transitive dependencies (non-key columns do not depend on other non-key columns)
- All lookup/reference data is in separate tables (`magnitude_category`)

```mermaid
erDiagram
    LOCATION {
        INTEGER location_id PK
        REAL    latitude
        REAL    longitude
        REAL    depth_km
        TEXT    place_description
        INTEGER grid_cell_lat
        INTEGER grid_cell_lon
        DATETIME created_at
    }

    EARTHQUAKE_EVENT {
        TEXT    event_id PK
        INTEGER location_id FK
        REAL    magnitude
        TEXT    magnitude_type
        DATETIME time_utc
        DATETIME updated_utc
        INTEGER updated_epoch_ms
        TEXT    place
        TEXT    alert
        TEXT    status
        INTEGER tsunami
        INTEGER sig
        TEXT    net
        INTEGER felt
        REAL    cdi
        REAL    mmi
        TEXT    event_type
        REAL    depth_km
        TEXT    url
        TEXT    raw_payload
        DATETIME ingested_at
    }

    MAGNITUDE_CATEGORY {
        INTEGER category_id PK
        TEXT    category_name
        REAL    min_magnitude
        REAL    max_magnitude
        TEXT    description
        TEXT    alert_color
    }

    WEATHER_OBSERVATION {
        INTEGER obs_id PK
        TEXT    event_id FK
        REAL    latitude
        REAL    longitude
        REAL    temperature_2m
        REAL    relative_humidity_2m
        REAL    wind_speed_10m
        REAL    wind_direction_10m
        REAL    precipitation
        INTEGER weather_code
        TEXT    weather_description
        REAL    surface_pressure
        REAL    match_distance_km
        DATETIME fetched_at
        DATETIME ingested_at
    }

    LOCATION ||--o{ EARTHQUAKE_EVENT : "has"
    EARTHQUAKE_EVENT ||--o{ WEATHER_OBSERVATION : "observed_at"
    MAGNITUDE_CATEGORY ||--o{ EARTHQUAKE_EVENT : "classifies"
```

## Table Descriptions

| Table | PK | Description |
|---|---|---|
| `location` | `location_id` | Unique 1°-grid geographic cells — avoids repeating lat/lon strings in earthquake rows |
| `earthquake_event` | `event_id` | One row per USGS earthquake event; FK to `location` |
| `magnitude_category` | `category_id` | Reference table — magnitude classification thresholds |
| `weather_observation` | `obs_id` | Weather reading nearest to each earthquake location |

## Normalization Decisions

### 1NF (First Normal Form)
- All columns are atomic (no multi-valued attributes)
- Each row uniquely identified by primary key
- Raw JSON stored in `raw_payload` TEXT column (not decomposed array)

### 2NF (Second Normal Form)
- All non-key attributes fully depend on the primary key
- `location` split from `earthquake_event` to remove lat/lon redundancy across events in the same region

### 3NF (Third Normal Form)
- No transitive dependencies:
  - `magnitude_category` stores classification logic separately — `magnitude_category` → `description` does not go through `earthquake_event`
  - `weather_observation` stores weather independently — `temperature_2m` does not functionally depend on `magnitude`
- Geographic data (`latitude`, `longitude`) only in `location`, never duplicated in `earthquake_event` directly (accessed via FK)

## Deduplication

See [deduplication.md](deduplication.md) for the full deduplication strategy.

**Summary:** `earthquake_event.event_id` is the USGS-assigned unique identifier. When an updated record arrives with the same `event_id` but a larger `updated_epoch_ms`, the existing row is replaced and the `raw_payload` column is updated. This preserves the latest USGS data while maintaining a single row per event.
