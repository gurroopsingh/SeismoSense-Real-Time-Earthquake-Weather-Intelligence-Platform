# SeismoSense — System Architecture

## High-Level Architecture

```mermaid
flowchart TD
    subgraph Sources["🌐 External Data Sources"]
        USGS["USGS FDSNWS API\nGeoJSON Earthquake Events"]
        OM["Open-Meteo API\nWeather Observations"]
    end

    subgraph Ingestion["📥 Ingestion Layer (src/ingest.py)"]
        ING["Fetch with retries\n+ exponential backoff\n+ rate-limit handling"]
        VAL["Validate JSON structure\n+ HTTP status checks"]
        LAND["Landing Zone\n(Raw JSON files)"]
    end

    subgraph NF3["🗄️ 3NF Relational (SQLite / PostgreSQL)"]
        NORM["normalize.py\nUpsert with dedup"]
        LOC["location table"]
        EQ["earthquake_event table"]
        WX["weather_observation table"]
        MC["magnitude_category table"]
    end

    subgraph Medallion["⚡ Databricks Medallion Architecture"]
        subgraph Bronze["🥉 Bronze (Raw)"]
            BEQ["bronze.earthquake_raw\n(Delta, raw JSON strings)"]
            BWX["bronze.weather_raw\n(Delta, raw JSON strings)"]
        end

        subgraph Silver["🥈 Silver (Parsed + Validated)"]
            SEQ["silver.earthquake_enriched\n(parsed, deduplicated)"]
            SWX["silver.weather_enriched\n(parsed, flattened)"]
        end

        subgraph Gold["🥇 Gold (Star Schema)"]
            FEQ["FactEarthquake"]
            FWX["FactWeather"]
            DD["DimDate"]
            DL["DimLocation"]
            DM["DimMagnitude"]
        end
    end

    subgraph Analytics["📊 Analytics & Dashboard"]
        SQL["Analytical SQL\nsql/analytical_queries.sql"]
        DASH["Databricks Dashboard\n(15 analytical queries)"]
    end

    subgraph Automation["🔄 Automation"]
        PIPE["pipeline.py\nEnd-to-end orchestration"]
        JOB["Databricks Workflow\n(scheduled job)"]
        DQ["Data Quality Checks\n(post-load assertions)"]
    end

    USGS -->|GeoJSON| ING
    OM -->|JSON| ING
    ING --> VAL --> LAND
    LAND --> NORM
    NORM --> LOC & EQ & WX & MC

    LAND -->|01_bronze.py| BEQ & BWX
    BEQ -->|02_silver.py| SEQ
    BWX -->|02_silver.py| SWX
    SEQ -->|03_gold.py| FEQ & DD & DL & DM
    SWX -->|03_gold.py| FWX & DL

    FEQ & FWX & DD & DL & DM --> SQL --> DASH
    PIPE --> ING & NORM & Bronze & Silver & Gold & DQ
    JOB -->|triggers| PIPE
```

## Data Flow Summary

| Stage | Technology | Storage | Update Mode |
|---|---|---|---|
| Ingestion | Python requests + tenacity | File system (JSON/GeoJSON) | Append (new timestamped files) |
| 3NF DB | SQLAlchemy + SQLite/Postgres | Relational tables | Upsert (by event_id + updated_epoch_ms) |
| Bronze | PySpark + Delta Lake | Delta table | Append |
| Silver | PySpark + Delta Lake | Delta table | Overwrite (full snapshot) |
| Gold | PySpark + Delta Lake | Delta table | Overwrite (full snapshot) |
| Analytics | Databricks SQL | Gold Delta tables | Read-only |

## Component Descriptions

### `src/ingest.py`
- Fetches USGS GeoJSON earthquakes with configurable date range, min magnitude, and limit
- Fetches Open-Meteo weather for deduplicated 1°-grid coordinate cells
- Implements: timeouts, HTTP status codes, retries with exponential backoff, rate-limit (429) handling
- Saves original, unmodified JSON responses to `landing_zone/`

### `src/weather_enrichment.py`
- Spatial nearest-neighbour join: matches each earthquake to closest weather observation
- Haversine distance calculation — skips matches beyond 500km threshold
- WMO weather code → human-readable description lookup

### `src/normalize.py`
- Loads landing zone files into 3NF relational schema
- Implements deduplication upsert logic
- Handles missing values, invalid records, and updated USGS events

### `src/transformations.py`
- PySpark Bronze/Silver/Gold transformation functions
- Data quality assertion checks (post-load validation)
- Star schema build: Dim + Fact table construction

### `src/pipeline.py`
- Orchestrates all 4 steps: ingest → normalize → medallion ETL → data quality
- Idempotent: safe to rerun
- Saves JSON run summary to `logs/`

### `notebooks/`
- Databricks-compatible Python notebooks for interactive medallion ETL
- Widget-parameterized for Unity Catalog path and run ID configuration
- Each notebook exits with JSON summary for Workflow chaining

## Databricks Free Edition Constraints

| Feature | Standard Databricks | Free Edition | SeismoSense Approach |
|---|---|---|---|
| Classic clusters | ✅ | ❌ | Use Serverless SQL Warehouse |
| Unity Catalog | ✅ | ✅ (limited) | Use default catalog or configure manually |
| Workflows/Jobs | ✅ | ✅ (limited runs) | Notebook-based workflow chain |
| Delta Lake | ✅ | ✅ | Full Delta support |
| MLflow | ✅ | ❌ | Not used in this project |
| DLT (Delta Live Tables) | ✅ | ❌ | Manual Bronze/Silver/Gold notebooks |
