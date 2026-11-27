-- =============================================================================
-- SeismoSense — Analytical SQL Queries
-- Compatible with: SQLite (local), Databricks SQL, Spark SQL
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 1. Total earthquake count in the dataset
-- ---------------------------------------------------------------------------
SELECT COUNT(*) AS total_earthquakes
FROM fact_earthquake;

-- ---------------------------------------------------------------------------
-- 2. Earthquake count by magnitude category
-- ---------------------------------------------------------------------------
SELECT
    magnitude_category,
    COUNT(*)        AS event_count,
    ROUND(AVG(magnitude), 2)  AS avg_magnitude,
    ROUND(MIN(magnitude), 2)  AS min_magnitude,
    ROUND(MAX(magnitude), 2)  AS max_magnitude
FROM fact_earthquake
GROUP BY magnitude_category
ORDER BY MAX(magnitude) DESC;

-- ---------------------------------------------------------------------------
-- 3. Average and maximum magnitude
-- ---------------------------------------------------------------------------
SELECT
    ROUND(AVG(magnitude), 3) AS average_magnitude,
    ROUND(MAX(magnitude), 3) AS maximum_magnitude,
    ROUND(MIN(magnitude), 3) AS minimum_magnitude,
    ROUND(STDDEV(magnitude), 3) AS stddev_magnitude
FROM fact_earthquake;

-- ---------------------------------------------------------------------------
-- 4. Earthquake trend by month (count + avg magnitude)
-- ---------------------------------------------------------------------------
SELECT
    year,
    month,
    COUNT(*)                   AS monthly_count,
    ROUND(AVG(magnitude), 2)   AS avg_magnitude,
    ROUND(MAX(magnitude), 2)   AS max_magnitude,
    SUM(CASE WHEN tsunami = 1 THEN 1 ELSE 0 END) AS tsunami_events
FROM fact_earthquake
GROUP BY year, month
ORDER BY year ASC, month ASC;

-- ---------------------------------------------------------------------------
-- 5. Earthquake count by geographic region
-- ---------------------------------------------------------------------------
SELECT
    region,
    COUNT(*)                   AS event_count,
    ROUND(AVG(magnitude), 2)   AS avg_magnitude,
    ROUND(MAX(magnitude), 2)   AS max_magnitude,
    SUM(CASE WHEN tsunami = 1 THEN 1 ELSE 0 END) AS tsunami_events
FROM fact_earthquake
GROUP BY region
ORDER BY event_count DESC;

-- ---------------------------------------------------------------------------
-- 6. Depth distribution (Shallow / Intermediate / Deep)
-- ---------------------------------------------------------------------------
SELECT
    depth_category,
    COUNT(*)                   AS event_count,
    ROUND(AVG(depth_km), 1)    AS avg_depth_km,
    ROUND(MIN(depth_km), 1)    AS min_depth_km,
    ROUND(MAX(depth_km), 1)    AS max_depth_km,
    ROUND(AVG(magnitude), 2)   AS avg_magnitude
FROM fact_earthquake
WHERE depth_km IS NOT NULL
GROUP BY depth_category
ORDER BY avg_depth_km ASC;

-- ---------------------------------------------------------------------------
-- 7. Weather conditions at earthquake locations
-- ---------------------------------------------------------------------------
SELECT
    fw.weather_description,
    COUNT(fw.weather_id)        AS location_count,
    ROUND(AVG(fw.temperature_2m), 1)        AS avg_temperature_c,
    ROUND(AVG(fw.wind_speed_10m), 1)        AS avg_wind_kmh,
    ROUND(AVG(fw.relative_humidity_2m), 1) AS avg_humidity_pct,
    ROUND(AVG(fw.precipitation), 2)         AS avg_precipitation_mm
FROM fact_weather fw
GROUP BY fw.weather_description
ORDER BY location_count DESC;

-- ---------------------------------------------------------------------------
-- 8. Top 10 most significant earthquakes
-- ---------------------------------------------------------------------------
SELECT
    event_id,
    place,
    magnitude,
    magnitude_category,
    depth_km,
    depth_category,
    time_utc,
    region,
    tsunami,
    sig,
    alert
FROM fact_earthquake
ORDER BY magnitude DESC
LIMIT 10;

-- ---------------------------------------------------------------------------
-- 9. Earthquakes with tsunami flag
-- ---------------------------------------------------------------------------
SELECT
    event_id,
    place,
    magnitude,
    depth_km,
    time_utc,
    region,
    alert
FROM fact_earthquake
WHERE tsunami = 1
ORDER BY magnitude DESC;

-- ---------------------------------------------------------------------------
-- 10. Earthquakes with USGS alert level breakdown
-- ---------------------------------------------------------------------------
SELECT
    COALESCE(alert, 'None') AS alert_level,
    COUNT(*)                AS event_count,
    ROUND(AVG(magnitude), 2) AS avg_magnitude
FROM fact_earthquake
GROUP BY COALESCE(alert, 'None')
ORDER BY event_count DESC;

-- ---------------------------------------------------------------------------
-- 11. Weekly earthquake trend
-- ---------------------------------------------------------------------------
SELECT
    year,
    week_of_year,
    COUNT(*)                   AS weekly_count,
    ROUND(AVG(magnitude), 2)   AS avg_magnitude,
    ROUND(MAX(magnitude), 2)   AS max_magnitude
FROM fact_earthquake
GROUP BY year, week_of_year
ORDER BY year ASC, week_of_year ASC;

-- ---------------------------------------------------------------------------
-- 12. Top reporting networks
-- ---------------------------------------------------------------------------
SELECT
    net                        AS network,
    COUNT(*)                   AS events_reported,
    ROUND(AVG(magnitude), 2)   AS avg_magnitude
FROM fact_earthquake
GROUP BY net
ORDER BY events_reported DESC
LIMIT 10;

-- ---------------------------------------------------------------------------
-- 13. Geographic hotspot grid (1-degree cells with >= 3 events)
-- ---------------------------------------------------------------------------
SELECT
    dl.grid_lat,
    dl.grid_lon,
    dl.region,
    COUNT(fe.event_id)         AS event_count,
    ROUND(AVG(fe.magnitude), 2) AS avg_magnitude,
    ROUND(MAX(fe.magnitude), 2) AS max_magnitude
FROM fact_earthquake fe
JOIN dim_location dl ON fe.location_key = dl.location_key
GROUP BY dl.grid_lat, dl.grid_lon, dl.region
HAVING COUNT(fe.event_id) >= 3
ORDER BY event_count DESC
LIMIT 25;

-- ---------------------------------------------------------------------------
-- 14. Magnitude vs. depth correlation (for scatter analysis)
-- ---------------------------------------------------------------------------
SELECT
    ROUND(magnitude, 1) AS mag_bin,
    ROUND(AVG(depth_km), 1) AS avg_depth_km,
    COUNT(*) AS count
FROM fact_earthquake
WHERE depth_km IS NOT NULL
GROUP BY ROUND(magnitude, 1)
ORDER BY mag_bin;

-- ---------------------------------------------------------------------------
-- 15. Daily earthquake summary dashboard widget
-- ---------------------------------------------------------------------------
SELECT
    DATE(time_utc) AS event_date,
    COUNT(*)        AS daily_count,
    ROUND(MAX(magnitude), 2) AS max_magnitude,
    SUM(CASE WHEN tsunami = 1 THEN 1 ELSE 0 END) AS tsunami_events,
    SUM(CASE WHEN alert IS NOT NULL THEN 1 ELSE 0 END) AS alerted_events
FROM fact_earthquake
GROUP BY DATE(time_utc)
ORDER BY event_date DESC
LIMIT 30;
