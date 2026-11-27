# Databricks notebook source
# MAGIC %md
# MAGIC # SeismoSense — 02 Silver Layer
# MAGIC **Medallion Architecture:** Bronze Delta tables → Parsed, Validated, Enriched Silver tables
# MAGIC
# MAGIC This notebook:
# MAGIC 1. Reads raw JSON strings from Bronze earthquake and weather tables
# MAGIC 2. Parses nested GeoJSON and Open-Meteo JSON structures
# MAGIC 3. Flattens coordinates, properties, and weather fields
# MAGIC 4. Derives magnitude categories, depth categories
# MAGIC 5. Validates records (nulls, range checks, type checks)
# MAGIC 6. Deduplicates by event_id — keeps latest updated_epoch_ms
# MAGIC 7. Writes clean, enriched records to Silver Delta tables

# COMMAND ----------

# DBTITLE 1,Configuration
import json
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import *

dbutils.widgets.text("catalog", "seismosense", "Unity Catalog name")
CATALOG = dbutils.widgets.get("catalog")

BRONZE_EQ  = f"{CATALOG}.bronze.earthquake_raw"
BRONZE_WX  = f"{CATALOG}.bronze.weather_raw"
SILVER_EQ  = f"{CATALOG}.silver.earthquake_enriched"
SILVER_WX  = f"{CATALOG}.silver.weather_enriched"

print(f"Source  : {BRONZE_EQ}")
print(f"Source  : {BRONZE_WX}")
print(f"Sink    : {SILVER_EQ}")
print(f"Sink    : {SILVER_WX}")

# COMMAND ----------

# MAGIC %md ## Silver — Earthquake Parsing & Validation

# COMMAND ----------

# DBTITLE 1,Parse Bronze earthquake JSON → structured Silver DataFrame
df_raw = spark.table(BRONZE_EQ)
print(f"Bronze earthquake rows: {df_raw.count():,}")

df_parsed = df_raw.select(
    F.get_json_object("raw_json", "$.id").alias("event_id"),
    F.get_json_object("raw_json", "$.properties.mag").cast(DoubleType()).alias("magnitude"),
    F.get_json_object("raw_json", "$.properties.magType").alias("magnitude_type"),
    F.get_json_object("raw_json", "$.properties.place").alias("place"),
    F.get_json_object("raw_json", "$.properties.time").cast(LongType()).alias("time_epoch_ms"),
    F.get_json_object("raw_json", "$.properties.updated").cast(LongType()).alias("updated_epoch_ms"),
    F.get_json_object("raw_json", "$.properties.tz").cast(IntegerType()).alias("tz_offset_min"),
    F.get_json_object("raw_json", "$.properties.url").alias("url"),
    F.get_json_object("raw_json", "$.properties.felt").cast(IntegerType()).alias("felt"),
    F.get_json_object("raw_json", "$.properties.cdi").cast(DoubleType()).alias("cdi"),
    F.get_json_object("raw_json", "$.properties.mmi").cast(DoubleType()).alias("mmi"),
    F.get_json_object("raw_json", "$.properties.alert").alias("alert"),
    F.get_json_object("raw_json", "$.properties.status").alias("status"),
    F.get_json_object("raw_json", "$.properties.tsunami").cast(IntegerType()).alias("tsunami"),
    F.get_json_object("raw_json", "$.properties.sig").cast(IntegerType()).alias("sig"),
    F.get_json_object("raw_json", "$.properties.net").alias("net"),
    F.get_json_object("raw_json", "$.properties.code").alias("code"),
    F.get_json_object("raw_json", "$.properties.nst").cast(IntegerType()).alias("nst"),
    F.get_json_object("raw_json", "$.properties.dmin").cast(DoubleType()).alias("dmin"),
    F.get_json_object("raw_json", "$.properties.rms").cast(DoubleType()).alias("rms"),
    F.get_json_object("raw_json", "$.properties.gap").cast(DoubleType()).alias("gap"),
    F.get_json_object("raw_json", "$.properties.type").alias("event_type"),
    F.get_json_object("raw_json", "$.properties.title").alias("title"),
    # GeoJSON: coordinates = [longitude, latitude, depth]
    F.get_json_object("raw_json", "$.geometry.coordinates[0]").cast(DoubleType()).alias("longitude"),
    F.get_json_object("raw_json", "$.geometry.coordinates[1]").cast(DoubleType()).alias("latitude"),
    F.get_json_object("raw_json", "$.geometry.coordinates[2]").cast(DoubleType()).alias("depth_km"),
    F.col("ingestion_timestamp"),
    F.col("pipeline_run_id"),
    F.col("file_name"),
    F.col("raw_json"),
)

# COMMAND ----------

# DBTITLE 1,Derive computed columns
df_enriched = (df_parsed
    .withColumn("time_utc",    (F.col("time_epoch_ms") / 1000).cast(TimestampType()))
    .withColumn("updated_utc", (F.col("updated_epoch_ms") / 1000).cast(TimestampType()))
    .withColumn("magnitude_category",
        F.when(F.col("magnitude") < 2.5, "Minor")
         .when(F.col("magnitude") < 4.0, "Light")
         .when(F.col("magnitude") < 5.0, "Moderate")
         .when(F.col("magnitude") < 6.0, "Strong")
         .when(F.col("magnitude") < 7.0, "Major")
         .when(F.col("magnitude") >= 7.0, "Great")
         .otherwise("Unknown")
    )
    .withColumn("depth_category",
        F.when(F.col("depth_km") < 70,   "Shallow")
         .when(F.col("depth_km") < 300,  "Intermediate")
         .when(F.col("depth_km") >= 300, "Deep")
         .otherwise("Unknown")
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# COMMAND ----------

# DBTITLE 1,Data Quality — filter invalid records
total_before = df_enriched.count()

df_valid = df_enriched.filter(
    F.col("event_id").isNotNull()
    & F.col("latitude").isNotNull()
    & F.col("longitude").isNotNull()
    & F.col("magnitude").isNotNull()
    & (F.col("magnitude") > 0)
    & F.col("latitude").between(-90, 90)
    & F.col("longitude").between(-180, 180)
)

total_after = df_valid.count()
dropped = total_before - total_after
print(f"Records before validation : {total_before:,}")
print(f"Records after  validation : {total_after:,}")
print(f"Records dropped (invalid) : {dropped:,}")

# COMMAND ----------

# DBTITLE 1,Deduplication — keep latest updated_epoch_ms per event_id
window_spec = Window.partitionBy("event_id").orderBy(F.col("updated_epoch_ms").desc())

df_deduped = (df_valid
    .withColumn("_rank", F.row_number().over(window_spec))
    .filter(F.col("_rank") == 1)
    .drop("_rank")
)

before_dedup = total_after
after_dedup  = df_deduped.count()
print(f"Before deduplication : {before_dedup:,}")
print(f"After  deduplication : {after_dedup:,}")
print(f"Duplicates removed   : {before_dedup - after_dedup:,}")

# COMMAND ----------

# DBTITLE 1,Write Silver earthquake Delta table (overwrite for idempotency)
(df_deduped.write
    .format("delta")
    .mode("overwrite")
    .option("mergeSchema", "true")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_EQ)
)
print(f"✓ Silver earthquake written → {SILVER_EQ} ({after_dedup:,} rows)")

# COMMAND ----------

# MAGIC %md ## Silver — Weather Parsing

# COMMAND ----------

# DBTITLE 1,Parse Bronze weather JSON → Silver weather DataFrame
try:
    df_wx_raw = spark.table(BRONZE_WX)
    wx_count = df_wx_raw.count()
    print(f"Bronze weather rows: {wx_count:,}")

    df_wx_silver = (df_wx_raw.select(
        F.col("latitude").alias("query_latitude"),
        F.col("longitude").alias("query_longitude"),
        F.get_json_object("raw_json", "$.current.temperature_2m").cast(FloatType()).alias("temperature_2m"),
        F.get_json_object("raw_json", "$.current.relative_humidity_2m").cast(FloatType()).alias("relative_humidity_2m"),
        F.get_json_object("raw_json", "$.current.wind_speed_10m").cast(FloatType()).alias("wind_speed_10m"),
        F.get_json_object("raw_json", "$.current.wind_direction_10m").cast(FloatType()).alias("wind_direction_10m"),
        F.get_json_object("raw_json", "$.current.precipitation").cast(FloatType()).alias("precipitation"),
        F.get_json_object("raw_json", "$.current.weather_code").cast(IntegerType()).alias("weather_code"),
        F.get_json_object("raw_json", "$.current.surface_pressure").cast(FloatType()).alias("surface_pressure"),
        F.get_json_object("raw_json", "$._fetched_at").alias("fetched_at"),
        F.col("ingestion_timestamp"),
        F.col("pipeline_run_id"),
    )
    .withColumn("weather_description",
        F.when(F.col("weather_code") == 0, "Clear sky")
         .when(F.col("weather_code").isin(1, 2, 3), "Cloudy")
         .when(F.col("weather_code").isin(45, 48), "Foggy")
         .when(F.col("weather_code").between(51, 67), "Rain/Drizzle")
         .when(F.col("weather_code").between(71, 77), "Snow")
         .when(F.col("weather_code").between(80, 82), "Showers")
         .when(F.col("weather_code").between(95, 99), "Thunderstorm")
         .otherwise("Unknown")
    )
    .withColumn("silver_processed_at", F.current_timestamp())
    )

    (df_wx_silver.write
        .format("delta")
        .mode("overwrite")
        .option("mergeSchema", "true")
        .option("overwriteSchema", "true")
        .saveAsTable(SILVER_WX)
    )
    print(f"✓ Silver weather written → {SILVER_WX} ({df_wx_silver.count():,} rows)")

except Exception as e:
    print(f"Weather table not available: {e}")

# COMMAND ----------

# MAGIC %md ## Verification

# COMMAND ----------

# DBTITLE 1,Silver earthquake summary statistics
print("Silver Earthquake — Magnitude Distribution:")
spark.table(SILVER_EQ).groupBy("magnitude_category").count().orderBy("count", ascending=False).show()

print("Silver Earthquake — Depth Distribution:")
spark.table(SILVER_EQ).groupBy("depth_category").count().orderBy("count", ascending=False).show()

print("Silver Earthquake — Sample Records:")
spark.table(SILVER_EQ).select(
    "event_id", "magnitude", "magnitude_category", "place",
    "depth_km", "depth_category", "time_utc", "latitude", "longitude"
).show(10, truncate=True)

# COMMAND ----------

# DBTITLE 1,Silver earthquake schema
spark.table(SILVER_EQ).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | Step | Count |
# MAGIC |------|-------|
# MAGIC | Bronze rows read | `total_before` |
# MAGIC | Validation passed | `total_after` |
# MAGIC | After deduplication | `after_dedup` |
# MAGIC | Invalid dropped | `dropped` |
# MAGIC
# MAGIC **Next:** Run notebook `03_gold.py` to build the analytical star schema.

# COMMAND ----------
dbutils.notebook.exit(json.dumps({
    "silver_eq_rows": after_dedup,
    "invalid_dropped": dropped,
}))
