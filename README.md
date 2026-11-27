# SeismoSense 🌍⚡
## Real-Time Earthquake & Weather Intelligence Platform

[![Python](https://img.shields.io/badge/Python-3.10+-blue)](https://python.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-green)](LICENSE)
[![Tests: 26 passed](https://img.shields.io/badge/Tests-26%20passed-brightgreen)]()
[![Platform: Databricks Free Edition](https://img.shields.io/badge/Platform-Databricks%20Free%20Edition-orange)]()

SeismoSense is a complete, end-to-end data engineering platform that ingests live earthquake data from the USGS FDSNWS API, enriches it with Open-Meteo weather observations, normalizes it into a 3NF relational schema, and builds a Databricks Medallion Architecture (Bronze → Silver → Gold) star schema for analytical dashboards.

---

## 📋 Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Data Sources](#data-sources)
3. [Project Structure](#project-structure)
4. [Installation & Configuration](#installation--configuration)
5. [Running the Pipeline](#running-the-pipeline)
6. [Database Schema (3NF)](#database-schema-3nf)
7. [Medallion Architecture (Databricks)](#medallion-architecture-databricks)
8. [Star Schema (Gold Layer)](#star-schema-gold-layer)
9. [Analytics & Dashboard](#analytics--dashboard)
10. [Databricks Setup](#databricks-setup)
11. [Testing](#testing)
12. [Deduplication Strategy](#deduplication-strategy)
13. [Demo Guide](#demo-guide)

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph APIs["External APIs"]
        USGS["USGS FDSNWS\nGeoJSON API"]
        OM["Open-Meteo\nWeather API"]
    end

    subgraph Ingestion["Ingestion (Python)"]
        ING["ingest.py\nRetries + Rate Limiting"]
        LZ["landing_zone/\nRaw JSON Files"]
    end

    subgraph DB["3NF Relational DB"]
        NORM["normalize.py"]
        SQL["SQLite / PostgreSQL"]
    end

    subgraph Databricks["Databricks Medallion"]
        BR["Bronze\nRaw Delta Tables"]
        SI["Silver\nParsed + Deduplicated"]
        GO["Gold\nStar Schema"]
    end

    subgraph Analytics["Analytics"]
        DASH["Dashboard\n15 Queries"]
    end

    USGS --> ING --> LZ --> NORM --> SQL
    LZ --> BR --> SI --> GO --> DASH
    OM --> ING
```

---

## Data Sources

| Source | API | Auth | Rate Limit |
|--------|-----|------|------------|
| **USGS Earthquake Events** | `https://earthquake.usgs.gov/fdsnws/event/1/query` | None (public) | ~1000 req/day |
| **Open-Meteo Weather** | `https://api.open-meteo.com/v1/forecast` | None (public) | ~10,000 req/day |

Both APIs are **completely free** with no API keys required.

---

## Project Structure

```
SeismoSense/
├── src/
│   ├── ingest.py              # USGS + Open-Meteo API ingestion
│   ├── weather_enrichment.py  # Spatial weather join (Haversine)
│   ├── normalize.py           # 3NF DB loader with upsert dedup
│   ├── transformations.py     # PySpark Bronze/Silver/Gold ETL
│   └── pipeline.py            # End-to-end orchestration
├── notebooks/
│   ├── 01_bronze.py           # Databricks Bronze notebook
│   ├── 02_silver.py           # Databricks Silver notebook
│   └── 03_gold.py             # Databricks Gold + analytics notebook
├── docs/
│   ├── architecture.md        # System architecture diagram
│   ├── er_diagram.md          # 3NF ER diagram (Mermaid)
│   ├── star_schema.md         # Gold star schema diagram
│   └── deduplication.md       # Deduplication strategy
├── sql/
│   ├── create_tables.sql      # 3NF DDL (SQLite/Postgres)
│   └── analytical_queries.sql # 15 analytical dashboard queries
├── landing_zone/
│   ├── usgs/                  # Raw USGS GeoJSON responses
│   ├── weather/               # Raw Open-Meteo JSON responses
│   └── sample_earthquakes.json # Representative 5-event sample
├── tests/
│   ├── test_ingest.py         # 22 unit tests for ingestion
│   └── test_normalize.py      # 4 unit tests for normalization
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

---

## Installation & Configuration

### Prerequisites

- Python 3.10+
- pip

### Install

```bash
git clone https://github.com/yourusername/SeismoSense.git
cd SeismoSense
pip install -r requirements.txt
```

### Configure Environment

```bash
cp .env.example .env
# Edit .env — no API keys needed for USGS or Open-Meteo
# Optional: set DATABASE_URL for PostgreSQL instead of SQLite
```

Key environment variables:

| Variable | Default | Description |
|---|---|---|
| `INGEST_START_DATE` | `2024-01-01` | Start date for earthquake fetch |
| `INGEST_END_DATE` | today | End date |
| `INGEST_MIN_MAG` | `2.5` | Minimum magnitude |
| `INGEST_LIMIT` | `100` | Max events per run |
| `REQUEST_TIMEOUT` | `30` | HTTP timeout in seconds |
| `MAX_RETRIES` | `5` | Max retry attempts |
| `DATABASE_URL` | SQLite | SQLAlchemy connection string |

---

## Running the Pipeline

### Option A: Full Pipeline (Ingestion + 3NF DB, no Spark)

```bash
# Run end-to-end without PySpark (local mode)
cd src
python pipeline.py --start-date 2024-01-01 --end-date 2024-03-31 \
  --min-magnitude 4.5 --limit 50 --max-weather-locations 20 --skip-spark
```

### Option B: Ingestion Only

```bash
cd src
python ingest.py --start-date 2024-01-01 --end-date 2024-03-31 \
  --min-magnitude 4.5 --limit 100 --max-weather-locations 50
```

Output files:
- `landing_zone/usgs/earthquakes_YYYYMMDDTHHMMSSZ.geojson`
- `landing_zone/weather/weather_YYYYMMDDTHHMMSSZ.json`

### Option C: 3NF Normalization Only

```bash
cd src
python normalize.py
# Auto-picks latest files from landing_zone/

# Or specify files explicitly:
python normalize.py \
  --usgs-file ../landing_zone/usgs/earthquakes_20261111T101523Z.geojson \
  --weather-file ../landing_zone/weather/weather_20261111T101543Z.json
```

### Option D: Full Pipeline (with PySpark, local mode)

```bash
# Requires Java 8+ and pyspark installed
cd src
python pipeline.py --start-date 2024-01-01 --limit 100
```

---

## Database Schema (3NF)

The 3NF relational schema eliminates all partial and transitive dependencies:

```mermaid
erDiagram
    LOCATION {
        INTEGER location_id PK
        REAL    latitude
        REAL    longitude
        INTEGER grid_cell_lat
        INTEGER grid_cell_lon
        TEXT    place_description
    }
    EARTHQUAKE_EVENT {
        TEXT    event_id PK
        INTEGER location_id FK
        REAL    magnitude
        TEXT    magnitude_type
        DATETIME time_utc
        INTEGER updated_epoch_ms
        TEXT    place
        TEXT    alert
        INTEGER tsunami
        TEXT    raw_payload
    }
    MAGNITUDE_CATEGORY {
        INTEGER category_id PK
        TEXT    category_name
        REAL    min_magnitude
        REAL    max_magnitude
    }
    WEATHER_OBSERVATION {
        INTEGER obs_id PK
        TEXT    event_id FK
        REAL    temperature_2m
        REAL    wind_speed_10m
        TEXT    weather_description
    }

    LOCATION ||--o{ EARTHQUAKE_EVENT : "has"
    EARTHQUAKE_EVENT ||--o{ WEATHER_OBSERVATION : "observed_at"
    MAGNITUDE_CATEGORY ||--o{ EARTHQUAKE_EVENT : "classifies"
```

**Initialize schema:**
```bash
sqlite3 seismosense.db < sql/create_tables.sql
```

**Actual counts after live ingestion (2024-01-01 to 2024-03-31, M≥4.5):**

| Table | Rows |
|---|---|
| `location` | 26 |
| `earthquake_event` | 50 |
| `weather_observation` | 43 |

---

## Medallion Architecture (Databricks)

### Bronze Layer — Raw Ingestion

Each USGS GeoJSON feature stored as a raw JSON string with metadata:

```
bronze.earthquake_raw   — raw_json | source | file_name | ingestion_timestamp | pipeline_run_id
bronze.weather_raw      — raw_json | source | latitude | longitude | ingestion_timestamp | pipeline_run_id
```

**Write mode:** `append` — all pipeline runs preserved for lineage.

### Silver Layer — Parsed & Validated

```
silver.earthquake_enriched — event_id | magnitude | place | time_utc | latitude | longitude | 
                              magnitude_category | depth_category | ... (30+ columns)
silver.weather_enriched    — query_latitude | query_longitude | temperature_2m | weather_description | ...
```

**Write mode:** `overwrite` — full deduplicated snapshot on each run.  
**Deduplication:** `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY updated_epoch_ms DESC)`

### Gold Layer — Star Schema

See [Star Schema](#star-schema-gold-layer) below.

### Running on Databricks

Upload notebooks from `notebooks/` to your Databricks workspace and run in order:

```
01_bronze.py → 02_silver.py → 03_gold.py
```

Configure the `catalog` widget to your Unity Catalog name and `landing_zone_path` to your Volume path.

---

## Star Schema (Gold Layer)

```mermaid
erDiagram
    FACT_EARTHQUAKE {
        STRING  event_id PK
        INTEGER date_key FK
        STRING  location_key FK
        INTEGER magnitude_key FK
        DOUBLE  magnitude
        STRING  magnitude_category
        DOUBLE  depth_km
        STRING  region
        INTEGER tsunami
    }
    DIM_DATE {
        INTEGER date_key PK
        INTEGER year
        INTEGER quarter
        INTEGER month
        INTEGER week_of_year
        BOOLEAN is_weekend
    }
    DIM_LOCATION {
        STRING  location_key PK
        INTEGER grid_lat
        INTEGER grid_lon
        STRING  region
        STRING  hemisphere_ns
    }
    DIM_MAGNITUDE {
        INTEGER magnitude_key PK
        STRING  category
        DOUBLE  min_magnitude
        DOUBLE  max_magnitude
        STRING  alert_color
    }
    FACT_WEATHER {
        LONG    weather_id PK
        STRING  location_key FK
        FLOAT   temperature_2m
        STRING  weather_description
    }

    DIM_DATE ||--o{ FACT_EARTHQUAKE : "time"
    DIM_LOCATION ||--o{ FACT_EARTHQUAKE : "where"
    DIM_MAGNITUDE ||--o{ FACT_EARTHQUAKE : "category"
    DIM_LOCATION ||--o{ FACT_WEATHER : "location"
```

---

## Analytics & Dashboard

The [`sql/analytical_queries.sql`](sql/analytical_queries.sql) file contains 15 dashboard queries:

| # | Query | Widget Type |
|---|---|---|
| 1 | Total earthquakes, avg/max magnitude | KPI cards |
| 2 | Count by magnitude category | Bar/pie chart |
| 3 | Average and maximum magnitude | Metric |
| 4 | Monthly trend (count + avg mag) | Line chart |
| 5 | By geographic region | Horizontal bar |
| 6 | Depth distribution | Bar chart |
| 7 | Weather conditions at locations | Pie chart |
| 8 | Top 10 most significant events | Table |
| 9 | Tsunami-flagged events | Filtered table |
| 10 | USGS alert level breakdown | Donut chart |
| 11 | Weekly trend | Time series |
| 12 | Top reporting networks | Bar chart |
| 13 | Geographic hotspot grid | Geo map |
| 14 | Magnitude vs. depth scatter | Scatter |
| 15 | Daily summary (last 30 days) | Table |

### Sample Results (Live Data — Q1 2024, M≥4.5)

```
Magnitude Distribution:
  Moderate (4.5–4.9): 37 events  avg=4.69
  Strong   (5.0–5.9): 13 events  avg=5.24

Top Earthquakes:
  M5.8  Rat Islands, Aleutian Islands, Alaska  depth=109km
  M5.8  34 km WNW of Filiatra, Greece          depth=27km
  M5.6  125 km NNW of Kimbe, Papua New Guinea  depth=571km
  M5.4  Kermadec Islands region                depth=10km

Unique Locations: 26 grid cells across 50 events
Weather Matched: 43/50 events (86%) enriched with weather data
```

---

## Databricks Setup (Free Edition)

> **Note:** Databricks Free Edition uses Serverless SQL Warehouse. Classic cluster creation is not available. All notebooks use the serverless-compatible `spark` session.

### Step-by-step

1. **Sign up** at [databricks.com/try-databricks](https://www.databricks.com/try-databricks)
2. **Create a Unity Catalog** named `seismosense` (or use default)
3. **Create a Volume** at `/Volumes/seismosense/landing/raw`
4. **Upload landing zone files** to the Volume:
   ```
   landing_zone/usgs/     → /Volumes/seismosense/landing/raw/usgs/
   landing_zone/weather/  → /Volumes/seismosense/landing/raw/weather/
   ```
5. **Import notebooks** from `notebooks/` into your workspace
6. **Run notebooks** in order: `01_bronze → 02_silver → 03_gold`
7. **Create Databricks Dashboard** using the SQL queries from `sql/analytical_queries.sql`

### Workflow (Automated Scheduling)

Create a Databricks Workflow:
1. Task 1: `01_bronze.py`
2. Task 2: `02_silver.py` (depends on Task 1)
3. Task 3: `03_gold.py` (depends on Task 2)

Schedule: Daily `0 6 * * *` (runs at 6 AM UTC)

---

## Testing

```bash
# Run all 26 unit tests
python -m pytest tests/ -v

# Run with coverage
python -m pytest tests/ --cov=src --cov-report=term-missing

# Run only integration tests (makes real API calls)
python -m pytest tests/ -m integration -v
```

**Test Results:**
```
============================= test session starts =============================
platform win32 -- Python 3.10.11, pytest-8.3.4
collected 26 items

tests/test_ingest.py::TestUSGSIngestion::test_fetch_usgs_earthquakes_success  PASSED
tests/test_ingest.py::TestUSGSIngestion::test_fetch_usgs_earthquakes_empty    PASSED
tests/test_ingest.py::TestUSGSIngestion::test_fetch_usgs_server_error_retries PASSED
tests/test_ingest.py::TestUSGSIngestion::test_fetch_usgs_client_error_raises  PASSED
tests/test_ingest.py::TestUSGSIngestion::test_rate_limit_handling             PASSED
tests/test_ingest.py::TestValidation::test_validate_usgs_response_valid       PASSED
tests/test_ingest.py::TestValidation::test_validate_usgs_response_wrong_type  PASSED
tests/test_ingest.py::TestValidation::test_validate_usgs_response_empty_features PASSED
tests/test_ingest.py::TestValidation::test_validate_weather_response_valid    PASSED
tests/test_ingest.py::TestValidation::test_validate_weather_response_missing_current PASSED
tests/test_ingest.py::TestCoordinateDeduplication::test_deduplicates_to_1_degree_grid PASSED
tests/test_ingest.py::TestCoordinateDeduplication::test_handles_missing_coordinates PASSED
tests/test_ingest.py::TestCoordinateDeduplication::test_returns_lat_lon_tuples PASSED
tests/test_ingest.py::TestFileSaving::test_save_usgs_response_creates_file    PASSED
tests/test_ingest.py::TestFileSaving::test_save_weather_response_creates_file PASSED
tests/test_ingest.py::TestWeatherEnrichment::test_haversine_distance          PASSED
tests/test_ingest.py::TestWeatherEnrichment::test_haversine_same_point        PASSED
tests/test_ingest.py::TestWeatherEnrichment::test_find_nearest_weather_matches PASSED
tests/test_ingest.py::TestWeatherEnrichment::test_find_nearest_weather_no_match_beyond_threshold PASSED
tests/test_ingest.py::TestWeatherEnrichment::test_enrich_earthquakes_adds_weather PASSED
tests/test_ingest.py::TestWeatherEnrichment::test_wmo_code_description        PASSED
tests/test_ingest.py::TestIntegration::test_full_ingestion_pipeline           PASSED
tests/test_normalize.py::TestNormalization::test_normalize_creates_tables      PASSED
tests/test_normalize.py::TestNormalization::test_deduplication_skips_same_version PASSED
tests/test_normalize.py::TestNormalization::test_deduplication_updates_newer_version PASSED
tests/test_normalize.py::TestNormalization::test_handles_missing_coordinates  PASSED

============================== 26 passed in 19.72s ============================
```

---

## Deduplication Strategy

USGS re-issues events as more data arrives. SeismoSense handles this via:

| Layer | Key | Strategy |
|---|---|---|
| Landing Zone | Timestamped filename | Append-only, never overwrites |
| 3NF DB | `event_id` + `updated_epoch_ms` | UPDATE if newer, SKIP if same/older |
| Bronze Delta | `pipeline_run_id` | Append all runs for lineage |
| Silver Delta | `event_id` → `ROW_NUMBER()` | Overwrite with deduplicated snapshot |
| Gold Delta | Derived from Silver | Overwrite |

See [`docs/deduplication.md`](docs/deduplication.md) for full documentation.

---

## Demo Guide (5-Minute Walkthrough)

### 1. Live API Ingestion (1 min)
```bash
cd src && python ingest.py --limit 50 --min-magnitude 4.5
# Shows: 50 USGS events + 20 weather locations fetched in ~21s
```

### 2. Raw JSON Landing Zone (30 sec)
```bash
ls landing_zone/usgs/      # timestamped .geojson files
ls landing_zone/weather/   # timestamped .json files
cat landing_zone/sample_earthquakes.json | python -m json.tool | head -50
```

### 3. Populated 3NF Tables (1 min)
```bash
python normalize.py
# Shows: 50 inserted, 0 errors
python tests/verify_db.py
# Shows: location=26, earthquake_event=50, weather_observation=43
```

### 4. Bronze/Silver/Gold (Databricks — 2 min)
- Open Databricks workspace
- Run `01_bronze.py` → verify Bronze Delta tables populated
- Run `02_silver.py` → verify Silver parsing + deduplication
- Run `03_gold.py` → verify Star Schema + run 8 analytical queries inline

### 5. Dashboard (30 sec)
- Open Databricks SQL → New Dashboard
- Paste queries from `sql/analytical_queries.sql`
- Charts auto-populate from Gold layer data

---

## Error Handling & Reliability

| Scenario | Handling |
|---|---|
| HTTP 5xx server error | Retry with exponential backoff (up to 5 attempts) |
| HTTP 429 rate limit | Sleep `Retry-After` seconds, then retry |
| HTTP 400 client error | Fail fast (no retry) |
| Connection timeout | 30s timeout; tenacity retry |
| Missing coordinates | Record skipped, logged, counted |
| Invalid JSON structure | Validation fails, error logged |
| Null event_id | Filtered out in Silver validation |
| Duplicate USGS events | Upsert — keep latest `updated_epoch_ms` |
| Partial weather failures | Individual location skipped; rest continue |
| Schema evolution | Delta `mergeSchema=true` on all Bronze/Silver writes |

---

## License

MIT License — see [LICENSE](LICENSE) for details.

---

*Built with ❤️ using Python, SQLAlchemy, PySpark, Delta Lake, USGS FDSNWS API, and Open-Meteo API.*
