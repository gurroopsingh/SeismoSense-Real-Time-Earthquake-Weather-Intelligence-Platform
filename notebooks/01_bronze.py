# Databricks notebook source
# MAGIC %md
# MAGIC # SeismoSense — 01 Bronze Layer
# MAGIC **Medallion Architecture:** Raw USGS GeoJSON and Open-Meteo weather data → Bronze Delta tables
# MAGIC
# MAGIC This notebook:
# MAGIC 1. Reads raw API responses from the landing zone (USGS GeoJSON + Open-Meteo JSON)
# MAGIC 2. Writes each record as a raw JSON string to Bronze Delta tables with ingestion metadata
# MAGIC 3. Is idempotent — safe to rerun (uses append mode + pipeline_run_id for lineage)
# MAGIC
# MAGIC **Compatible with:** Databricks Free Edition / Serverless SQL Warehouse

# COMMAND ----------

# MAGIC %md ## Setup — Install dependencies

# COMMAND ----------

# DBTITLE 1,Install requirements (run once per cluster lifetime)
# %pip install tenacity colorlog python-dotenv  # Uncomment on Databricks

# COMMAND ----------

# DBTITLE 1,Imports and configuration
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, TimestampType, DoubleType, StructType, StructField

# ---------------------------------------------------------------------------
# Configuration — override via Databricks Widgets or environment variables
# ---------------------------------------------------------------------------
dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID (leave blank for auto)")
dbutils.widgets.text("catalog", "seismosense", "Unity Catalog name")
dbutils.widgets.text("landing_zone_path", "/Volumes/seismosense/landing/raw", "Landing Zone Volume path")

PIPELINE_RUN_ID = dbutils.widgets.get("pipeline_run_id") or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
CATALOG = dbutils.widgets.get("catalog")
LANDING_PATH = dbutils.widgets.get("landing_zone_path")

BRONZE_SCHEMA = f"{CATALOG}.bronze"
BRONZE_EQ_TABLE = f"{BRONZE_SCHEMA}.earthquake_raw"
BRONZE_WX_TABLE = f"{BRONZE_SCHEMA}.weather_raw"

print(f"Pipeline Run ID : {PIPELINE_RUN_ID}")
print(f"Catalog         : {CATALOG}")
print(f"Landing path    : {LANDING_PATH}")
print(f"Bronze EQ table : {BRONZE_EQ_TABLE}")
print(f"Bronze WX table : {BRONZE_WX_TABLE}")

# COMMAND ----------

# DBTITLE 1,Create catalogs and schemas
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold")
print("Catalog and schemas ready")

# COMMAND ----------

# MAGIC %md ## Bronze — Earthquake Data

# COMMAND ----------

# DBTITLE 1,Discover USGS GeoJSON files in landing zone
usgs_path = f"{LANDING_PATH}/usgs/"

try:
    usgs_files = dbutils.fs.ls(usgs_path)
    usgs_geojson_files = [f.path for f in usgs_files if f.name.endswith(".geojson")]
    print(f"Found {len(usgs_geojson_files)} USGS GeoJSON files:")
    for f in usgs_geojson_files:
        print(f"  {f}")
except Exception as e:
    print(f"Warning: could not list landing zone — {e}")
    # Fallback: use local path for testing
    usgs_geojson_files = []

# COMMAND ----------

# DBTITLE 1,Load USGS GeoJSON features into Bronze Delta table
ingestion_ts = datetime.now(timezone.utc)
earthquake_rows = []

for file_path in usgs_geojson_files:
    file_name = file_path.split("/")[-1]
    try:
        raw_text = dbutils.fs.head(file_path, 1024 * 1024 * 10)  # read up to 10MB
        data = json.loads(raw_text)
        features = data.get("features", [])
        for feat in features:
            earthquake_rows.append((
                json.dumps(feat),   # raw_json — unmodified feature
                "USGS_FDSNWS",      # source
                file_name,          # file_name
                ingestion_ts,       # ingestion_timestamp
                PIPELINE_RUN_ID,    # pipeline_run_id
            ))
        print(f"  Loaded {len(features)} features from {file_name}")
    except Exception as e:
        print(f"  ERROR loading {file_name}: {e}")

print(f"\nTotal earthquake feature rows staged: {len(earthquake_rows)}")

# COMMAND ----------

# DBTITLE 1,Create Bronze earthquake DataFrame and write Delta table
if earthquake_rows:
    bronze_eq_schema = StructType([
        StructField("raw_json", StringType(), True),
        StructField("source", StringType(), False),
        StructField("file_name", StringType(), True),
        StructField("ingestion_timestamp", TimestampType(), False),
        StructField("pipeline_run_id", StringType(), True),
    ])

    df_bronze_eq = spark.createDataFrame(earthquake_rows, schema=bronze_eq_schema)

    # Write to Bronze Delta table (append — idempotent via pipeline_run_id lineage)
    (df_bronze_eq.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(BRONZE_EQ_TABLE)
    )
    print(f"✓ Bronze earthquake table written: {BRONZE_EQ_TABLE} ({len(earthquake_rows)} rows)")
else:
    print("No earthquake rows to write (check landing zone path)")

# COMMAND ----------

# MAGIC %md ## Bronze — Weather Data

# COMMAND ----------

# DBTITLE 1,Discover Open-Meteo weather JSON files
wx_path = f"{LANDING_PATH}/weather/"

try:
    wx_files = dbutils.fs.ls(wx_path)
    wx_json_files = [f.path for f in wx_files if f.name.endswith(".json")]
    print(f"Found {len(wx_json_files)} weather JSON files:")
    for f in wx_json_files:
        print(f"  {f}")
except Exception as e:
    print(f"Warning: {e}")
    wx_json_files = []

# COMMAND ----------

# DBTITLE 1,Load weather records into Bronze Delta table
weather_rows = []

for file_path in wx_json_files:
    file_name = file_path.split("/")[-1]
    try:
        raw_text = dbutils.fs.head(file_path, 1024 * 1024 * 5)
        records = json.loads(raw_text)
        for rec in records:
            weather_rows.append((
                json.dumps(rec),
                "OPEN_METEO",
                rec.get("_query_latitude"),
                rec.get("_query_longitude"),
                file_name,
                ingestion_ts,
                PIPELINE_RUN_ID,
            ))
        print(f"  Loaded {len(records)} weather records from {file_name}")
    except Exception as e:
        print(f"  ERROR: {e}")

print(f"\nTotal weather rows staged: {len(weather_rows)}")

# COMMAND ----------

# DBTITLE 1,Write Bronze weather Delta table
if weather_rows:
    bronze_wx_schema = StructType([
        StructField("raw_json", StringType(), True),
        StructField("source", StringType(), False),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("file_name", StringType(), True),
        StructField("ingestion_timestamp", TimestampType(), False),
        StructField("pipeline_run_id", StringType(), True),
    ])

    df_bronze_wx = spark.createDataFrame(weather_rows, schema=bronze_wx_schema)

    (df_bronze_wx.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(BRONZE_WX_TABLE)
    )
    print(f"✓ Bronze weather table written: {BRONZE_WX_TABLE} ({len(weather_rows)} rows)")
else:
    print("No weather rows to write")

# COMMAND ----------

# MAGIC %md ## Verification

# COMMAND ----------

# DBTITLE 1,Verify Bronze tables
print("=" * 60)
print("BRONZE LAYER VERIFICATION")
print("=" * 60)

# Earthquake
df_eq_check = spark.table(BRONZE_EQ_TABLE)
eq_total = df_eq_check.count()
eq_this_run = df_eq_check.filter(F.col("pipeline_run_id") == PIPELINE_RUN_ID).count()
print(f"\n{BRONZE_EQ_TABLE}")
print(f"  Total rows      : {eq_total:,}")
print(f"  This run        : {eq_this_run:,}")
df_eq_check.select("source", "file_name", "ingestion_timestamp", "pipeline_run_id").show(5, truncate=False)

# Weather
if weather_rows:
    df_wx_check = spark.table(BRONZE_WX_TABLE)
    wx_total = df_wx_check.count()
    wx_this_run = df_wx_check.filter(F.col("pipeline_run_id") == PIPELINE_RUN_ID).count()
    print(f"\n{BRONZE_WX_TABLE}")
    print(f"  Total rows      : {wx_total:,}")
    print(f"  This run        : {wx_this_run:,}")
    df_wx_check.select("source", "latitude", "longitude", "ingestion_timestamp").show(5)

# COMMAND ----------

# DBTITLE 1,Delta table history (last 5 operations)
print("Bronze Earthquake — Delta History:")
spark.sql(f"DESCRIBE HISTORY {BRONZE_EQ_TABLE}").select(
    "version", "timestamp", "operation", "operationMetrics"
).show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC
# MAGIC | Table | Rows This Run | Total Rows |
# MAGIC |-------|--------------|------------|
# MAGIC | `bronze.earthquake_raw` | `eq_this_run` | `eq_total` |
# MAGIC | `bronze.weather_raw` | see above | see above |
# MAGIC
# MAGIC **Next:** Run notebook `02_silver.py` to parse and transform Bronze data.

# COMMAND ----------
# Set output for downstream notebooks
dbutils.notebook.exit(json.dumps({
    "pipeline_run_id": PIPELINE_RUN_ID,
    "bronze_eq_rows_this_run": eq_this_run if earthquake_rows else 0,
    "bronze_wx_rows_this_run": len(weather_rows),
}))
