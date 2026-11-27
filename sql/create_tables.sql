-- =============================================================================
-- SeismoSense — Normalized 3NF Schema (PostgreSQL / SQLite compatible)
-- =============================================================================
-- Schema: 3rd Normal Form — eliminates transitive dependencies.
-- Primary deduplication key: earthquake_event.event_id (USGS assigned)
-- Update strategy: replace row if updated_epoch_ms is newer (see deduplication.md)
-- Raw payload preserved in raw_payload JSON column for full traceability.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Table: location
-- Stores unique geographic regions at ~1-degree grid precision.
-- Normalized out of earthquake_event to avoid repetition of lat/lon strings.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS location (
    location_id       INTEGER       PRIMARY KEY AUTOINCREMENT,
    latitude          REAL          NOT NULL,
    longitude         REAL          NOT NULL,
    depth_km          REAL,
    place_description TEXT,
    grid_cell_lat     INTEGER       NOT NULL,  -- floor(latitude)
    grid_cell_lon     INTEGER       NOT NULL,  -- floor(longitude)
    created_at        DATETIME      DEFAULT (DATETIME('now')),
    CONSTRAINT uq_location_grid UNIQUE (grid_cell_lat, grid_cell_lon)
);

CREATE INDEX IF NOT EXISTS idx_location_grid
    ON location (grid_cell_lat, grid_cell_lon);

CREATE INDEX IF NOT EXISTS idx_location_coords
    ON location (latitude, longitude);

-- ---------------------------------------------------------------------------
-- Table: earthquake_event
-- One row per unique USGS earthquake event.
-- FK → location for geographic data.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS earthquake_event (
    event_id          TEXT          PRIMARY KEY,          -- USGS event ID e.g. "us7000kmpb"
    location_id       INTEGER       REFERENCES location(location_id) ON DELETE SET NULL,
    magnitude         REAL          CHECK (magnitude > 0),
    magnitude_type    TEXT,                               -- ml, mb, mw, etc.
    time_utc          DATETIME,
    updated_utc       DATETIME,
    updated_epoch_ms  INTEGER,                            -- for deduplication comparison
    place             TEXT,
    alert             TEXT          CHECK (alert IN ('green','yellow','orange','red') OR alert IS NULL),
    status            TEXT          CHECK (status IN ('automatic','reviewed','deleted') OR status IS NULL),
    tsunami           INTEGER       DEFAULT 0 CHECK (tsunami IN (0, 1)),
    sig               INTEGER,                            -- USGS significance score 0-1000
    net               TEXT,                               -- contributing network code
    felt              INTEGER,                            -- # of "Did You Feel It?" reports
    cdi               REAL,                               -- Community Internet Intensity Map value
    mmi               REAL,                               -- Modified Mercalli Intensity
    event_type        TEXT          DEFAULT 'earthquake',
    depth_km          REAL          CHECK (depth_km >= 0 OR depth_km IS NULL),
    url               TEXT,
    raw_payload       TEXT,                               -- original JSON blob for traceability
    ingested_at       DATETIME      DEFAULT (DATETIME('now'))
);

CREATE INDEX IF NOT EXISTS idx_eq_location
    ON earthquake_event (location_id);

CREATE INDEX IF NOT EXISTS idx_eq_time
    ON earthquake_event (time_utc);

CREATE INDEX IF NOT EXISTS idx_eq_magnitude
    ON earthquake_event (magnitude);

CREATE INDEX IF NOT EXISTS idx_eq_updated
    ON earthquake_event (updated_epoch_ms);

-- ---------------------------------------------------------------------------
-- Table: magnitude_category
-- Reference / lookup table — magnitude classification.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS magnitude_category (
    category_id   INTEGER  PRIMARY KEY AUTOINCREMENT,
    category_name TEXT     NOT NULL UNIQUE,
    min_magnitude REAL     NOT NULL,
    max_magnitude REAL     NOT NULL,
    description   TEXT,
    alert_color   TEXT
);

INSERT OR IGNORE INTO magnitude_category
    (category_name, min_magnitude, max_magnitude, description, alert_color)
VALUES
    ('Minor',    0.0, 2.5, 'Rarely felt',                        'Green'),
    ('Light',    2.5, 4.0, 'Often felt, minor damage',           'Yellow'),
    ('Moderate', 4.0, 5.0, 'Notable shaking, some damage',       'Orange'),
    ('Strong',   5.0, 6.0, 'Strong shaking, structural damage',  'OrangeRed'),
    ('Major',    6.0, 7.0, 'Serious damage over large areas',    'Red'),
    ('Great',    7.0, 10.0,'Severe damage, can cause tsunamis',  'DarkRed');

-- ---------------------------------------------------------------------------
-- Table: weather_observation
-- Weather at the earthquake location at the time of data collection.
-- FK → earthquake_event (event_id) for traceability.
-- Multiple observations per event possible (re-runs), latest used for analysis.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS weather_observation (
    obs_id               INTEGER  PRIMARY KEY AUTOINCREMENT,
    event_id             TEXT     REFERENCES earthquake_event(event_id) ON DELETE CASCADE,
    latitude             REAL,
    longitude            REAL,
    temperature_2m       REAL,                   -- °C
    relative_humidity_2m REAL,                   -- %
    wind_speed_10m       REAL,                   -- km/h
    wind_direction_10m   REAL,                   -- degrees (0-360)
    precipitation        REAL,                   -- mm
    weather_code         INTEGER,                -- WMO code
    weather_description  TEXT,
    surface_pressure     REAL,                   -- hPa
    match_distance_km    REAL,                   -- haversine distance to nearest weather obs
    fetched_at           DATETIME,
    ingested_at          DATETIME DEFAULT (DATETIME('now'))
);

CREATE INDEX IF NOT EXISTS idx_weather_event
    ON weather_observation (event_id);

-- ---------------------------------------------------------------------------
-- View: enriched_earthquake_view
-- Convenience view joining all 3NF tables for analytical queries.
-- ---------------------------------------------------------------------------
CREATE VIEW IF NOT EXISTS enriched_earthquake_view AS
SELECT
    e.event_id,
    e.magnitude,
    mc.category_name                             AS magnitude_category,
    e.magnitude_type,
    e.place,
    e.time_utc,
    e.updated_utc,
    e.alert,
    e.status,
    e.tsunami,
    e.sig,
    e.felt,
    e.cdi,
    e.mmi,
    e.depth_km,
    l.latitude,
    l.longitude,
    l.grid_cell_lat,
    l.grid_cell_lon,
    w.temperature_2m,
    w.relative_humidity_2m,
    w.wind_speed_10m,
    w.precipitation,
    w.weather_description,
    e.ingested_at
FROM earthquake_event e
LEFT JOIN location l
    ON e.location_id = l.location_id
LEFT JOIN magnitude_category mc
    ON e.magnitude >= mc.min_magnitude
   AND e.magnitude <  mc.max_magnitude
LEFT JOIN (
    -- Most recent weather observation per event
    SELECT obs_id, event_id, temperature_2m, relative_humidity_2m,
           wind_speed_10m, precipitation, weather_description
    FROM weather_observation
    WHERE obs_id IN (
        SELECT MAX(obs_id) FROM weather_observation GROUP BY event_id
    )
) w ON e.event_id = w.event_id;

-- ---------------------------------------------------------------------------
-- Views: Analytical Star Schema (Gold Layer Compatibility)
-- Enables running analytical_queries.sql directly against SQLite
-- ---------------------------------------------------------------------------

CREATE VIEW IF NOT EXISTS dim_magnitude AS
SELECT
    category_id AS magnitude_key,
    category_name AS category,
    min_magnitude,
    max_magnitude,
    description,
    alert_color
FROM magnitude_category;

CREATE VIEW IF NOT EXISTS dim_location AS
SELECT
    PRINTF('%d_%d', grid_cell_lat, grid_cell_lon) AS location_key,
    grid_cell_lat AS grid_lat,
    grid_cell_lon AS grid_lon,
    latitude,
    longitude,
    place_description AS representative_place,
    depth_km AS avg_depth_km,
    1 AS event_count,
    CASE WHEN latitude >= 0 THEN 'Northern' ELSE 'Southern' END AS hemisphere_ns,
    CASE WHEN longitude >= 0 THEN 'Eastern' ELSE 'Western' END AS hemisphere_ew,
    CASE
        WHEN latitude BETWEEN 0 AND 90 AND longitude BETWEEN -168 AND -50 THEN 'North America'
        WHEN latitude BETWEEN -60 AND 15 AND longitude BETWEEN -82 AND -34 THEN 'South America'
        WHEN latitude BETWEEN 35 AND 72 AND longitude BETWEEN -10 AND 60 THEN 'Europe'
        WHEN latitude BETWEEN -40 AND 40 AND longitude BETWEEN -20 AND 55 THEN 'Africa'
        WHEN latitude BETWEEN 0 AND 80 AND longitude BETWEEN 55 AND 180 THEN 'Asia'
        WHEN latitude BETWEEN -50 AND 0 AND longitude BETWEEN 110 AND 180 THEN 'Oceania'
        WHEN latitude < -55 THEN 'Antarctica'
        WHEN latitude BETWEEN -30 AND 30 AND (longitude BETWEEN -180 AND -80 OR longitude BETWEEN 140 AND 180) THEN 'Pacific Ocean'
        ELSE 'Other / Ocean'
    END AS region
FROM location;

CREATE VIEW IF NOT EXISTS dim_date AS
SELECT DISTINCT
    CAST(STRFTIME('%Y%m%d', time_utc) AS INTEGER) AS date_key,
    DATE(time_utc) AS event_date,
    CAST(STRFTIME('%Y', time_utc) AS INTEGER) AS year,
    (CAST(STRFTIME('%m', time_utc) AS INTEGER) + 2) / 3 AS quarter,
    CAST(STRFTIME('%m', time_utc) AS INTEGER) AS month,
    STRFTIME('%m', time_utc) AS month_name,
    CAST(STRFTIME('%d', time_utc) AS INTEGER) AS day,
    CAST(STRFTIME('%w', time_utc) AS INTEGER) AS day_of_week,
    STRFTIME('%w', time_utc) AS day_name,
    CAST(STRFTIME('%W', time_utc) AS INTEGER) AS week_of_year,
    CASE WHEN STRFTIME('%w', time_utc) IN ('0', '6') THEN 1 ELSE 0 END AS is_weekend
FROM earthquake_event
WHERE time_utc IS NOT NULL;

CREATE VIEW IF NOT EXISTS fact_earthquake AS
SELECT
    e.event_id,
    CAST(STRFTIME('%Y%m%d', e.time_utc) AS INTEGER) AS date_key,
    PRINTF('%d_%d', l.grid_cell_lat, l.grid_cell_lon) AS location_key,
    mc.category_id AS magnitude_key,
    e.magnitude,
    e.magnitude_type,
    mc.category_name AS magnitude_category,
    e.depth_km,
    CASE
        WHEN e.depth_km < 70 THEN 'Shallow'
        WHEN e.depth_km < 300 THEN 'Intermediate'
        ELSE 'Deep'
    END AS depth_category,
    e.time_utc,
    e.place,
    dl.region,
    e.alert,
    e.status,
    e.tsunami,
    e.sig,
    e.felt,
    e.cdi,
    e.mmi,
    e.net,
    l.latitude,
    l.longitude,
    CAST(STRFTIME('%Y', e.time_utc) AS INTEGER) AS year,
    (CAST(STRFTIME('%m', e.time_utc) AS INTEGER) + 2) / 3 AS quarter,
    CAST(STRFTIME('%m', e.time_utc) AS INTEGER) AS month,
    CAST(STRFTIME('%W', e.time_utc) AS INTEGER) AS week_of_year,
    'local_3nf_sync' AS pipeline_run_id,
    e.ingested_at AS gold_processed_at
FROM earthquake_event e
LEFT JOIN location l ON e.location_id = l.location_id
LEFT JOIN magnitude_category mc ON e.magnitude >= mc.min_magnitude AND e.magnitude < mc.max_magnitude
LEFT JOIN dim_location dl ON PRINTF('%d_%d', l.grid_cell_lat, l.grid_cell_lon) = dl.location_key;

CREATE VIEW IF NOT EXISTS fact_weather AS
SELECT
    w.obs_id AS weather_id,
    PRINTF('%d_%d', CAST(ROUND(w.latitude) AS INTEGER), CAST(ROUND(w.longitude) AS INTEGER)) AS location_key,
    w.latitude AS query_latitude,
    w.longitude AS query_longitude,
    w.temperature_2m,
    w.relative_humidity_2m,
    w.wind_speed_10m,
    w.wind_direction_10m,
    w.precipitation,
    w.weather_code,
    w.weather_description,
    w.surface_pressure,
    w.fetched_at,
    'local_3nf_sync' AS pipeline_run_id,
    w.ingested_at AS gold_processed_at
FROM weather_observation w;
