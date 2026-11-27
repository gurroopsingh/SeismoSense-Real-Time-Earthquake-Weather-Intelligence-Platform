# SeismoSense — Gold Layer Star Schema Diagram

## Star Schema Overview

The Gold layer implements a **star schema** optimised for analytical queries. The central `FactEarthquake` table links to four dimension tables via surrogate keys.

```mermaid
erDiagram
    FACT_EARTHQUAKE {
        STRING  event_id PK
        INTEGER date_key FK
        STRING  location_key FK
        INTEGER magnitude_key FK
        DOUBLE  magnitude
        STRING  magnitude_type
        STRING  magnitude_category
        DOUBLE  depth_km
        STRING  depth_category
        TIMESTAMP time_utc
        STRING  place
        STRING  region
        STRING  alert
        STRING  status
        INTEGER tsunami
        INTEGER sig
        INTEGER felt
        DOUBLE  cdi
        DOUBLE  mmi
        STRING  net
        DOUBLE  latitude
        DOUBLE  longitude
        INTEGER year
        INTEGER quarter
        INTEGER month
        INTEGER week_of_year
        STRING  pipeline_run_id
        TIMESTAMP gold_processed_at
    }

    FACT_WEATHER {
        LONG    weather_id PK
        STRING  location_key FK
        DOUBLE  query_latitude
        DOUBLE  query_longitude
        FLOAT   temperature_2m
        FLOAT   relative_humidity_2m
        FLOAT   wind_speed_10m
        FLOAT   wind_direction_10m
        FLOAT   precipitation
        INTEGER weather_code
        STRING  weather_description
        FLOAT   surface_pressure
        STRING  fetched_at
        STRING  pipeline_run_id
        TIMESTAMP gold_processed_at
    }

    DIM_DATE {
        INTEGER date_key PK
        DATE    event_date
        INTEGER year
        INTEGER quarter
        INTEGER month
        STRING  month_name
        INTEGER day
        INTEGER day_of_week
        STRING  day_name
        INTEGER week_of_year
        BOOLEAN is_weekend
    }

    DIM_LOCATION {
        STRING  location_key PK
        INTEGER grid_lat
        INTEGER grid_lon
        DOUBLE  latitude
        DOUBLE  longitude
        STRING  representative_place
        DOUBLE  avg_depth_km
        LONG    event_count
        STRING  hemisphere_ns
        STRING  hemisphere_ew
        STRING  region
    }

    DIM_MAGNITUDE {
        INTEGER magnitude_key PK
        STRING  category
        DOUBLE  min_magnitude
        DOUBLE  max_magnitude
        STRING  description
        STRING  alert_color
    }

    DIM_DATE ||--o{ FACT_EARTHQUAKE : "time_dimension"
    DIM_LOCATION ||--o{ FACT_EARTHQUAKE : "location_dimension"
    DIM_MAGNITUDE ||--o{ FACT_EARTHQUAKE : "magnitude_dimension"
    DIM_LOCATION ||--o{ FACT_WEATHER : "location_dimension"
```

## Table Descriptions

### Fact Tables

| Table | Grain | Rows (typical) | Description |
|---|---|---|---|
| `FactEarthquake` | One row per USGS earthquake event | ~100–10,000 | Central fact: all earthquake measures |
| `FactWeather` | One row per unique weather observation location | ~20–100 | Weather conditions at earthquake coordinate grid cells |

### Dimension Tables

| Table | Key | Cardinality | Description |
|---|---|---|---|
| `DimDate` | `date_key` (YYYYMMDD int) | Low (days in dataset) | Full date breakdown: year, quarter, month, week, day, weekend flag |
| `DimLocation` | `location_key` (lat_lon string) | Medium (1°-grid cells) | Geographic grid cells with region classification and hemisphere |
| `DimMagnitude` | `magnitude_key` (1–6) | Fixed (6 rows) | Magnitude category thresholds: Minor → Great |

## Key Design Decisions

### 1. Conformed Date Dimension
`DimDate` is built from actual earthquake timestamps, ensuring no phantom dates.  
`date_key` uses YYYYMMDD integer format for fast joins and human readability.

### 2. Location Key via 1°-Grid Cell
Instead of a floating-point surrogate key, `location_key` = `"grid_lat_grid_lon"` string.  
This makes location joins intuitive and allows adding new locations without sequence conflicts.

### 3. Magnitude as Degenerate + Dimension
- `magnitude` (measure) stored directly in `FactEarthquake` for aggregations
- `magnitude_key` FK → `DimMagnitude` for categorical grouping and alert-color encoding

### 4. FactWeather as Supporting Fact
`FactWeather` is a **supporting fact table** (not a pure dimension) since it contains measures  
(temperature, humidity, wind). It joins to `DimLocation` for geographic analysis.

### 5. Idempotent Overwrite
All Gold tables use `mode("overwrite")` — running the Gold notebook multiple times produces  
the same result. Source of truth is always the Silver layer.

## Analytical Capabilities

| Dashboard Widget | Query Pattern |
|---|---|
| Total earthquake count | `COUNT(*)` on `FactEarthquake` |
| Magnitude category pie | `GROUP BY magnitude_category` |
| Trend over time | `GROUP BY year, month` |
| By region bar chart | `JOIN DimLocation GROUP BY region` |
| Depth distribution | `GROUP BY depth_category` |
| Weather at locations | `FactWeather GROUP BY weather_description` |
| Hotspot map | `JOIN DimLocation` with lat/lon for geo plotting |
| Top 10 earthquakes | `ORDER BY magnitude DESC LIMIT 10` |
