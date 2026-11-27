# Databricks notebook source
# MAGIC %md
# MAGIC # SeismoSense — 03 Gold Layer (Star Schema)
# MAGIC **Medallion Architecture:** Silver → Gold analytical star schema
# MAGIC
# MAGIC This notebook builds the Gold layer consisting of:
# MAGIC - `DimDate`         — time dimension
# MAGIC - `DimLocation`     — geographic dimension with region classification
# MAGIC - `DimMagnitude`    — magnitude category lookup
# MAGIC - `FactEarthquake`  — central fact table with all measures
# MAGIC - `FactWeather`     — weather observations at earthquake locations
# MAGIC
# MAGIC Then runs analytical SQL queries to populate the dashboard.

# COMMAND ----------

# DBTITLE 1,Configuration
import json
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import *

dbutils.widgets.text("catalog", "seismosense", "Unity Catalog name")
CATALOG = dbutils.widgets.get("catalog")

SILVER_EQ   = f"{CATALOG}.silver.earthquake_enriched"
SILVER_WX   = f"{CATALOG}.silver.weather_enriched"
GOLD_SCHEMA = f"{CATALOG}.gold"

print(f"Building Gold layer in: {GOLD_SCHEMA}")

# COMMAND ----------

# MAGIC %md ## Dimension Tables

# COMMAND ----------

# DBTITLE 1,DimDate — time dimension from earthquake timestamps
df_silver = spark.table(SILVER_EQ)

df_dim_date = (df_silver
    .select(F.to_date("time_utc").alias("event_date"))
    .distinct()
    .filter(F.col("event_date").isNotNull())
    .select(
        F.date_format("event_date", "yyyyMMdd").cast(IntegerType()).alias("date_key"),
        F.col("event_date"),
        F.year("event_date").alias("year"),
        F.quarter("event_date").alias("quarter"),
        F.month("event_date").alias("month"),
        F.date_format("event_date", "MMMM").alias("month_name"),
        F.dayofmonth("event_date").alias("day"),
        F.dayofweek("event_date").alias("day_of_week"),
        F.date_format("event_date", "EEEE").alias("day_name"),
        F.weekofyear("event_date").alias("week_of_year"),
        F.when(F.dayofweek("event_date").isin(1, 7), True).otherwise(False).alias("is_weekend"),
    )
)

(df_dim_date.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.dim_date")
)
dim_date_count = df_dim_date.count()
print(f"✓ DimDate written: {dim_date_count:,} rows")

# COMMAND ----------

# DBTITLE 1,DimLocation — geographic dimension with region classification
df_locs = (df_silver
    .withColumn("grid_lat", F.round("latitude", 0).cast(IntegerType()))
    .withColumn("grid_lon", F.round("longitude", 0).cast(IntegerType()))
    .groupBy("grid_lat", "grid_lon")
    .agg(
        F.first("latitude").alias("latitude"),
        F.first("longitude").alias("longitude"),
        F.first("place").alias("representative_place"),
        F.avg("depth_km").alias("avg_depth_km"),
        F.count("*").alias("event_count"),
    )
    .withColumn("location_key", F.concat_ws("_", F.col("grid_lat").cast(StringType()), F.col("grid_lon").cast(StringType())))
    .withColumn("hemisphere_ns",
        F.when(F.col("latitude") >= 0, "Northern").otherwise("Southern"))
    .withColumn("hemisphere_ew",
        F.when(F.col("longitude") >= 0, "Eastern").otherwise("Western"))
    .withColumn("region",
        F.when(
            (F.col("latitude").between(0, 90)) & (F.col("longitude").between(-168, -50)),
            "North America"
        ).when(
            (F.col("latitude").between(-60, 15)) & (F.col("longitude").between(-82, -34)),
            "South America"
        ).when(
            (F.col("latitude").between(35, 72)) & (F.col("longitude").between(-10, 60)),
            "Europe"
        ).when(
            (F.col("latitude").between(-40, 40)) & (F.col("longitude").between(-20, 55)),
            "Africa"
        ).when(
            (F.col("latitude").between(0, 80)) & (F.col("longitude").between(55, 180)),
            "Asia"
        ).when(
            (F.col("latitude").between(-50, 0)) & (F.col("longitude").between(110, 180)),
            "Oceania"
        ).when(F.col("latitude") < -55, "Antarctica")
        .when(
            (F.col("latitude").between(-30, 30)) &
            (F.col("longitude").between(-180, -80) | F.col("longitude").between(140, 180)),
            "Pacific Ocean"
        )
        .otherwise("Other / Ocean")
    )
)

(df_locs.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.dim_location")
)
dim_loc_count = df_locs.count()
print(f"✓ DimLocation written: {dim_loc_count:,} rows")

# COMMAND ----------

# DBTITLE 1,DimMagnitude — magnitude category lookup
mag_data = [
    (1, "Minor",    0.0,  2.5,  "Rarely felt",                       "Green"),
    (2, "Light",    2.5,  4.0,  "Often felt, minor damage",          "Yellow"),
    (3, "Moderate", 4.0,  5.0,  "Notable shaking, some damage",      "Orange"),
    (4, "Strong",   5.0,  6.0,  "Strong shaking, structural damage", "OrangeRed"),
    (5, "Major",    6.0,  7.0,  "Serious damage over large areas",   "Red"),
    (6, "Great",    7.0,  10.0, "Severe damage, may cause tsunamis", "DarkRed"),
]
mag_schema = StructType([
    StructField("magnitude_key",  IntegerType()),
    StructField("category",       StringType()),
    StructField("min_magnitude",  DoubleType()),
    StructField("max_magnitude",  DoubleType()),
    StructField("description",    StringType()),
    StructField("alert_color",    StringType()),
])
df_dim_mag = spark.createDataFrame(mag_data, schema=mag_schema)

(df_dim_mag.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.dim_magnitude")
)
print(f"✓ DimMagnitude written: {df_dim_mag.count()} rows")

# COMMAND ----------

# MAGIC %md ## Fact Tables

# COMMAND ----------

# DBTITLE 1,FactEarthquake — central analytical fact table
df_loc  = spark.table(f"{GOLD_SCHEMA}.dim_location")
df_date = spark.table(f"{GOLD_SCHEMA}.dim_date")
df_mag  = spark.table(f"{GOLD_SCHEMA}.dim_magnitude")

# Join Silver with dimension tables
df_fact = (df_silver
    .withColumn("grid_lat", F.round("latitude", 0).cast(IntegerType()))
    .withColumn("grid_lon", F.round("longitude", 0).cast(IntegerType()))
    .join(
        df_loc.select("grid_lat", "grid_lon", "location_key", "region"),
        on=["grid_lat", "grid_lon"],
        how="left",
    )
    .withColumn("event_date", F.to_date("time_utc"))
    .withColumn("date_key", F.date_format("time_utc", "yyyyMMdd").cast(IntegerType()))
    .join(
        df_date.select("date_key", "year", "quarter", "month", "week_of_year"),
        on="date_key",
        how="left",
    )
    .join(
        df_mag.select(
            "magnitude_key",
            F.col("category").alias("mag_category"),
            F.col("min_magnitude").alias("mag_min"),
            F.col("max_magnitude").alias("mag_max"),
        ),
        on=(F.col("magnitude") >= F.col("mag_min")) & (F.col("magnitude") < F.col("mag_max")),
        how="left",
    )
    .select(
        "event_id",
        "date_key",
        "location_key",
        "magnitude_key",
        "magnitude",
        "magnitude_type",
        F.col("mag_category").alias("magnitude_category"),
        "depth_km",
        "depth_category",
        "time_utc",
        "place",
        "region",
        "alert",
        "status",
        "tsunami",
        "sig",
        "felt",
        "cdi",
        "mmi",
        "net",
        "latitude",
        "longitude",
        "year",
        "quarter",
        "month",
        "week_of_year",
        "pipeline_run_id",
        F.current_timestamp().alias("gold_processed_at"),
    )
    .distinct()
)

(df_fact.write
    .format("delta")
    .mode("overwrite")
    .option("mergeSchema", "true")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{GOLD_SCHEMA}.fact_earthquake")
)
fact_eq_count = df_fact.count()
print(f"✓ FactEarthquake written: {fact_eq_count:,} rows")

# COMMAND ----------

# DBTITLE 1,FactWeather — weather observations at earthquake locations
try:
    df_wx = spark.table(SILVER_WX)

    df_fact_wx = (df_wx
        .withColumn("grid_lat", F.round("query_latitude", 0).cast(IntegerType()))
        .withColumn("grid_lon", F.round("query_longitude", 0).cast(IntegerType()))
        .join(
            df_loc.select("grid_lat", "grid_lon", "location_key"),
            on=["grid_lat", "grid_lon"],
            how="left",
        )
        .select(
            F.monotonically_increasing_id().alias("weather_id"),
            "location_key",
            F.col("query_latitude"),
            F.col("query_longitude"),
            "temperature_2m",
            "relative_humidity_2m",
            "wind_speed_10m",
            "wind_direction_10m",
            "precipitation",
            "weather_code",
            "weather_description",
            "surface_pressure",
            "fetched_at",
            "pipeline_run_id",
            F.current_timestamp().alias("gold_processed_at"),
        )
    )

    (df_fact_wx.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{GOLD_SCHEMA}.fact_weather")
    )
    fact_wx_count = df_fact_wx.count()
    print(f"✓ FactWeather written: {fact_wx_count:,} rows")

except Exception as e:
    print(f"FactWeather skipped: {e}")
    fact_wx_count = 0

# COMMAND ----------

# MAGIC %md ## Analytical Queries & Dashboard Data

# COMMAND ----------

# DBTITLE 1,Q1 — Total earthquakes
spark.sql(f"""
SELECT COUNT(*) AS total_earthquakes,
       ROUND(AVG(magnitude), 2) AS avg_magnitude,
       ROUND(MAX(magnitude), 2) AS max_magnitude,
       ROUND(MIN(magnitude), 2) AS min_magnitude
FROM {GOLD_SCHEMA}.fact_earthquake
""").show()

# COMMAND ----------

# DBTITLE 1,Q2 — Earthquakes by magnitude category
spark.sql(f"""
SELECT magnitude_category,
       COUNT(*) AS event_count,
       ROUND(AVG(magnitude), 2) AS avg_magnitude,
       ROUND(MAX(magnitude), 2) AS max_magnitude
FROM {GOLD_SCHEMA}.fact_earthquake
GROUP BY magnitude_category
ORDER BY MAX(magnitude) DESC
""").show()

# COMMAND ----------

# DBTITLE 1,Q3 — Monthly earthquake trend
spark.sql(f"""
SELECT year, month,
       COUNT(*) AS monthly_count,
       ROUND(AVG(magnitude), 2) AS avg_magnitude,
       ROUND(MAX(magnitude), 2) AS max_magnitude,
       SUM(CASE WHEN tsunami = 1 THEN 1 ELSE 0 END) AS tsunami_events
FROM {GOLD_SCHEMA}.fact_earthquake
GROUP BY year, month
ORDER BY year, month
""").show(24)

# COMMAND ----------

# DBTITLE 1,Q4 — Earthquakes by region
spark.sql(f"""
SELECT region,
       COUNT(*) AS event_count,
       ROUND(AVG(magnitude), 2) AS avg_magnitude,
       ROUND(MAX(magnitude), 2) AS max_magnitude
FROM {GOLD_SCHEMA}.fact_earthquake
GROUP BY region
ORDER BY event_count DESC
""").show()

# COMMAND ----------

# DBTITLE 1,Q5 — Depth distribution
spark.sql(f"""
SELECT depth_category,
       COUNT(*) AS event_count,
       ROUND(AVG(depth_km), 1) AS avg_depth_km,
       ROUND(AVG(magnitude), 2) AS avg_magnitude
FROM {GOLD_SCHEMA}.fact_earthquake
WHERE depth_km IS NOT NULL
GROUP BY depth_category
ORDER BY avg_depth_km
""").show()

# COMMAND ----------

# DBTITLE 1,Q6 — Weather conditions at earthquake locations
try:
    spark.sql(f"""
    SELECT weather_description,
           COUNT(*) AS location_count,
           ROUND(AVG(temperature_2m), 1) AS avg_temp_c,
           ROUND(AVG(wind_speed_10m), 1) AS avg_wind_kmh,
           ROUND(AVG(relative_humidity_2m), 1) AS avg_humidity_pct
    FROM {GOLD_SCHEMA}.fact_weather
    GROUP BY weather_description
    ORDER BY location_count DESC
    """).show()
except Exception as e:
    print(f"Weather query skipped: {e}")

# COMMAND ----------

# DBTITLE 1,Q7 — Top 10 most significant earthquakes
spark.sql(f"""
SELECT event_id, place, magnitude, magnitude_category,
       depth_km, depth_category, time_utc, region, tsunami, alert
FROM {GOLD_SCHEMA}.fact_earthquake
ORDER BY magnitude DESC
LIMIT 10
""").show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Q8 — Geographic hotspots (1-degree grid cells ≥ 3 events)
spark.sql(f"""
SELECT dl.grid_lat, dl.grid_lon, dl.region,
       COUNT(fe.event_id) AS event_count,
       ROUND(AVG(fe.magnitude), 2) AS avg_magnitude,
       ROUND(MAX(fe.magnitude), 2) AS max_magnitude
FROM {GOLD_SCHEMA}.fact_earthquake fe
JOIN {GOLD_SCHEMA}.dim_location dl ON fe.location_key = dl.location_key
GROUP BY dl.grid_lat, dl.grid_lon, dl.region
HAVING COUNT(fe.event_id) >= 2
ORDER BY event_count DESC
LIMIT 20
""").show()

# COMMAND ----------

# MAGIC %md ## Summary

# COMMAND ----------

print("=" * 60)
print("GOLD LAYER — STAR SCHEMA SUMMARY")
print("=" * 60)
print(f"  DimDate        : {dim_date_count:>8,} rows")
print(f"  DimLocation    : {dim_loc_count:>8,} rows")
print(f"  DimMagnitude   : {df_dim_mag.count():>8,} rows")
print(f"  FactEarthquake : {fact_eq_count:>8,} rows")
print(f"  FactWeather    : {fact_wx_count:>8,} rows")
print("=" * 60)

# COMMAND ----------
dbutils.notebook.exit(json.dumps({
    "fact_earthquake_rows": fact_eq_count,
    "fact_weather_rows": fact_wx_count,
    "dim_date_rows": dim_date_count,
    "dim_location_rows": dim_loc_count,
}))
