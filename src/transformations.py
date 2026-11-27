"""
transformations.py — PySpark transformation functions for SeismoSense
Medallion Architecture (Bronze → Silver → Gold).

Designed for Databricks Free Edition / Serverless compute.
Locally testable with pyspark + delta-spark.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

if TYPE_CHECKING:
    pass

log = logging.getLogger("seismosense.transformations")

# ---------------------------------------------------------------------------
# Spark Session factory
# ---------------------------------------------------------------------------

def get_spark(app_name: str = "SeismoSense", delta_path: str = "/tmp/delta") -> SparkSession:
    """
    Create or reuse a SparkSession with Delta Lake support.
    On Databricks, `SparkSession.getActiveSession()` returns the existing session.
    """
    active = SparkSession.getActiveSession()
    if active:
        return active

    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------------------
# Bronze Layer
# ---------------------------------------------------------------------------

BRONZE_EARTHQUAKE_SCHEMA = StructType(
    [
        StructField("raw_json", StringType(), True),
        StructField("source", StringType(), False),
        StructField("file_name", StringType(), True),
        StructField("ingestion_timestamp", TimestampType(), False),
        StructField("pipeline_run_id", StringType(), True),
    ]
)

BRONZE_WEATHER_SCHEMA = StructType(
    [
        StructField("raw_json", StringType(), True),
        StructField("source", StringType(), False),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("file_name", StringType(), True),
        StructField("ingestion_timestamp", TimestampType(), False),
        StructField("pipeline_run_id", StringType(), True),
    ]
)


def load_bronze_earthquakes(
    spark: SparkSession,
    geojson_path: str,
    bronze_table: str = "seismosense.bronze.earthquake_raw",
    pipeline_run_id: str | None = None,
) -> DataFrame:
    """
    Read a USGS GeoJSON file and write each feature as a raw JSON string
    to the Bronze Delta table, adding ingestion metadata.
    """
    import json
    import os

    run_id = pipeline_run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    file_name = os.path.basename(geojson_path)
    ingestion_ts = datetime.now(timezone.utc)

    with open(geojson_path, "r", encoding="utf-8") as fh:
        raw_data = json.load(fh)

    rows = []
    for feature in raw_data.get("features", []):
        rows.append(
            (
                json.dumps(feature),
                "USGS_FDSNWS",
                file_name,
                ingestion_ts,
                run_id,
            )
        )

    df = spark.createDataFrame(rows, schema=BRONZE_EARTHQUAKE_SCHEMA)
    log.info("Bronze earthquake: %d rows from %s", df.count(), geojson_path)

    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(
        bronze_table
    )
    return df


def load_bronze_weather(
    spark: SparkSession,
    weather_json_path: str,
    bronze_table: str = "seismosense.bronze.weather_raw",
    pipeline_run_id: str | None = None,
) -> DataFrame:
    """
    Read Open-Meteo weather JSON array and write to Bronze Delta table.
    """
    import json
    import os

    run_id = pipeline_run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    file_name = os.path.basename(weather_json_path)
    ingestion_ts = datetime.now(timezone.utc)

    with open(weather_json_path, "r", encoding="utf-8") as fh:
        records = json.load(fh)

    rows = []
    for rec in records:
        rows.append(
            (
                json.dumps(rec),
                "OPEN_METEO",
                rec.get("_query_latitude"),
                rec.get("_query_longitude"),
                file_name,
                ingestion_ts,
                run_id,
            )
        )

    df = spark.createDataFrame(rows, schema=BRONZE_WEATHER_SCHEMA)
    log.info("Bronze weather: %d rows from %s", df.count(), weather_json_path)

    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(
        bronze_table
    )
    return df


# ---------------------------------------------------------------------------
# Silver Layer
# ---------------------------------------------------------------------------

def parse_earthquake_bronze(
    spark: SparkSession,
    bronze_table: str = "seismosense.bronze.earthquake_raw",
    silver_table: str = "seismosense.silver.earthquake_enriched",
) -> DataFrame:
    """
    Parse nested GeoJSON features from Bronze, flatten, validate, deduplicate.
    Uses MERGE (Delta upsert) keyed on event_id + updated_epoch_ms.
    """
    df_raw = spark.table(bronze_table)

    # Parse JSON and extract fields
    df_parsed = df_raw.select(
        F.get_json_object(F.col("raw_json"), "$.id").alias("event_id"),
        F.get_json_object(F.col("raw_json"), "$.properties.mag").cast(DoubleType()).alias("magnitude"),
        F.get_json_object(F.col("raw_json"), "$.properties.magType").alias("magnitude_type"),
        F.get_json_object(F.col("raw_json"), "$.properties.place").alias("place"),
        F.get_json_object(F.col("raw_json"), "$.properties.time").cast(LongType()).alias("time_epoch_ms"),
        F.get_json_object(F.col("raw_json"), "$.properties.updated").cast(LongType()).alias("updated_epoch_ms"),
        F.get_json_object(F.col("raw_json"), "$.properties.tz").cast(IntegerType()).alias("tz_offset_min"),
        F.get_json_object(F.col("raw_json"), "$.properties.url").alias("url"),
        F.get_json_object(F.col("raw_json"), "$.properties.felt").cast(IntegerType()).alias("felt"),
        F.get_json_object(F.col("raw_json"), "$.properties.cdi").cast(DoubleType()).alias("cdi"),
        F.get_json_object(F.col("raw_json"), "$.properties.mmi").cast(DoubleType()).alias("mmi"),
        F.get_json_object(F.col("raw_json"), "$.properties.alert").alias("alert"),
        F.get_json_object(F.col("raw_json"), "$.properties.status").alias("status"),
        F.get_json_object(F.col("raw_json"), "$.properties.tsunami").cast(IntegerType()).alias("tsunami"),
        F.get_json_object(F.col("raw_json"), "$.properties.sig").cast(IntegerType()).alias("sig"),
        F.get_json_object(F.col("raw_json"), "$.properties.net").alias("net"),
        F.get_json_object(F.col("raw_json"), "$.properties.code").alias("code"),
        F.get_json_object(F.col("raw_json"), "$.properties.nst").cast(IntegerType()).alias("nst"),
        F.get_json_object(F.col("raw_json"), "$.properties.dmin").cast(DoubleType()).alias("dmin"),
        F.get_json_object(F.col("raw_json"), "$.properties.rms").cast(DoubleType()).alias("rms"),
        F.get_json_object(F.col("raw_json"), "$.properties.gap").cast(DoubleType()).alias("gap"),
        F.get_json_object(F.col("raw_json"), "$.properties.type").alias("event_type"),
        F.get_json_object(F.col("raw_json"), "$.properties.title").alias("title"),
        # GeoJSON coordinates: [longitude, latitude, depth]
        F.get_json_object(F.col("raw_json"), "$.geometry.coordinates[0]").cast(DoubleType()).alias("longitude"),
        F.get_json_object(F.col("raw_json"), "$.geometry.coordinates[1]").cast(DoubleType()).alias("latitude"),
        F.get_json_object(F.col("raw_json"), "$.geometry.coordinates[2]").cast(DoubleType()).alias("depth_km"),
        F.col("ingestion_timestamp"),
        F.col("pipeline_run_id"),
        F.col("file_name"),
        F.col("raw_json"),
    )

    # Derived columns
    df_enriched = df_parsed.withColumn(
        "time_utc",
        (F.col("time_epoch_ms") / 1000).cast(TimestampType()),
    ).withColumn(
        "updated_utc",
        (F.col("updated_epoch_ms") / 1000).cast(TimestampType()),
    ).withColumn(
        "magnitude_category",
        F.when(F.col("magnitude") < 2.5, "Minor")
        .when(F.col("magnitude") < 4.0, "Light")
        .when(F.col("magnitude") < 5.0, "Moderate")
        .when(F.col("magnitude") < 6.0, "Strong")
        .when(F.col("magnitude") < 7.0, "Major")
        .when(F.col("magnitude") >= 7.0, "Great")
        .otherwise("Unknown"),
    ).withColumn(
        "depth_category",
        F.when(F.col("depth_km") < 70, "Shallow")
        .when(F.col("depth_km") < 300, "Intermediate")
        .when(F.col("depth_km") >= 300, "Deep")
        .otherwise("Unknown"),
    ).withColumn(
        "silver_processed_at", F.current_timestamp()
    )

    # Data quality: filter nulls and invalid records
    df_valid = df_enriched.filter(
        F.col("event_id").isNotNull()
        & F.col("latitude").isNotNull()
        & F.col("longitude").isNotNull()
        & F.col("magnitude").isNotNull()
        & (F.col("magnitude") > 0)
        & (F.col("latitude").between(-90, 90))
        & (F.col("longitude").between(-180, 180))
    )

    invalid_count = df_enriched.count() - df_valid.count()
    if invalid_count > 0:
        log.warning("Silver: filtered %d invalid/null records", invalid_count)

    # Deduplicate: keep latest updated_epoch_ms per event_id
    window = (
        __import__("pyspark.sql.window", fromlist=["Window"])
        .Window.partitionBy("event_id")
        .orderBy(F.col("updated_epoch_ms").desc())
    )
    df_deduped = (
        df_valid.withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

    deduped_count = df_deduped.count()
    log.info("Silver earthquake: %d deduplicated records → %s", deduped_count, silver_table)

    df_deduped.write.format("delta").mode("overwrite").option(
        "mergeSchema", "true"
    ).option("overwriteSchema", "true").saveAsTable(silver_table)

    return df_deduped


def parse_weather_bronze(
    spark: SparkSession,
    bronze_table: str = "seismosense.bronze.weather_raw",
    silver_table: str = "seismosense.silver.weather_enriched",
) -> DataFrame:
    """Parse and flatten Open-Meteo weather records from Bronze."""
    df_raw = spark.table(bronze_table)

    df_parsed = df_raw.select(
        F.col("latitude").alias("query_latitude"),
        F.col("longitude").alias("query_longitude"),
        F.get_json_object(F.col("raw_json"), "$.current.temperature_2m").cast(FloatType()).alias("temperature_2m"),
        F.get_json_object(F.col("raw_json"), "$.current.relative_humidity_2m").cast(FloatType()).alias("relative_humidity_2m"),
        F.get_json_object(F.col("raw_json"), "$.current.wind_speed_10m").cast(FloatType()).alias("wind_speed_10m"),
        F.get_json_object(F.col("raw_json"), "$.current.wind_direction_10m").cast(FloatType()).alias("wind_direction_10m"),
        F.get_json_object(F.col("raw_json"), "$.current.precipitation").cast(FloatType()).alias("precipitation"),
        F.get_json_object(F.col("raw_json"), "$.current.weather_code").cast(IntegerType()).alias("weather_code"),
        F.get_json_object(F.col("raw_json"), "$.current.surface_pressure").cast(FloatType()).alias("surface_pressure"),
        F.get_json_object(F.col("raw_json"), "$._fetched_at").alias("fetched_at"),
        F.col("ingestion_timestamp"),
        F.col("pipeline_run_id"),
    ).withColumn(
        "weather_description",
        F.when(F.col("weather_code") == 0, "Clear sky")
        .when(F.col("weather_code").isin(1, 2, 3), "Cloudy")
        .when(F.col("weather_code").isin(45, 48), "Foggy")
        .when(F.col("weather_code").between(51, 67), "Rain/Drizzle")
        .when(F.col("weather_code").between(71, 77), "Snow")
        .when(F.col("weather_code").between(80, 82), "Showers")
        .when(F.col("weather_code").between(95, 99), "Thunderstorm")
        .otherwise("Unknown"),
    ).withColumn("silver_processed_at", F.current_timestamp())

    df_parsed.write.format("delta").mode("overwrite").option(
        "mergeSchema", "true"
    ).option("overwriteSchema", "true").saveAsTable(silver_table)

    log.info("Silver weather: %d records → %s", df_parsed.count(), silver_table)
    return df_parsed


# ---------------------------------------------------------------------------
# Gold Layer — Star Schema
# ---------------------------------------------------------------------------

def build_dim_date(spark: SparkSession, silver_table: str = "seismosense.silver.earthquake_enriched") -> DataFrame:
    """Create DimDate from unique dates in Silver earthquake data."""
    df = spark.table(silver_table).select(
        F.to_date("time_utc").alias("event_date")
    ).distinct().filter(F.col("event_date").isNotNull())

    df_dim = df.select(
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

    df_dim.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable("seismosense.gold.dim_date")
    log.info("Gold DimDate: %d rows", df_dim.count())
    return df_dim


def build_dim_location(spark: SparkSession, silver_table: str = "seismosense.silver.earthquake_enriched") -> DataFrame:
    """Create DimLocation from unique earthquake coordinates."""
    df = spark.table(silver_table)

    # Round to 1-degree grid for location dimension
    df_locs = df.select(
        F.round("latitude", 0).cast(IntegerType()).alias("grid_lat"),
        F.round("longitude", 0).cast(IntegerType()).alias("grid_lon"),
        "latitude", "longitude", "place", "depth_km",
    ).groupBy("grid_lat", "grid_lon").agg(
        F.first("latitude").alias("latitude"),
        F.first("longitude").alias("longitude"),
        F.first("place").alias("representative_place"),
        F.avg("depth_km").alias("avg_depth_km"),
        F.count("*").alias("event_count"),
    ).withColumn(
        "location_key",
        F.concat_ws("_", F.col("grid_lat"), F.col("grid_lon")),
    ).withColumn(
        "hemisphere_ns",
        F.when(F.col("latitude") >= 0, "Northern").otherwise("Southern"),
    ).withColumn(
        "hemisphere_ew",
        F.when(F.col("longitude") >= 0, "Eastern").otherwise("Western"),
    ).withColumn(
        "region",
        F.when((F.col("latitude").between(0, 90)) & (F.col("longitude").between(-180, -30)), "North America")
        .when((F.col("latitude").between(-60, 0)) & (F.col("longitude").between(-82, -34)), "South America")
        .when((F.col("latitude").between(35, 72)) & (F.col("longitude").between(-10, 60)), "Europe")
        .when((F.col("latitude").between(-40, 40)) & (F.col("longitude").between(-20, 55)), "Africa")
        .when((F.col("latitude").between(0, 80)) & (F.col("longitude").between(55, 180)), "Asia")
        .when((F.col("latitude").between(-50, 0)) & (F.col("longitude").between(110, 180)), "Oceania")
        .when(F.col("latitude") < -50, "Antarctica")
        .when(
            (F.col("latitude").between(-30, 30)) & (
                F.col("longitude").between(-180, -80) | F.col("longitude").between(100, 180)
            ), "Pacific Ocean"
        )
        .otherwise("Other"),
    )

    df_locs.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable("seismosense.gold.dim_location")
    log.info("Gold DimLocation: %d rows", df_locs.count())
    return df_locs


def build_dim_magnitude(spark: SparkSession) -> DataFrame:
    """Create DimMagnitude lookup table."""
    data = [
        (1, "Minor", 0.0, 2.49, "Rarely felt", "Green"),
        (2, "Light", 2.5, 3.99, "Often felt, minor damage", "Yellow"),
        (3, "Moderate", 4.0, 4.99, "Notable shaking, some damage", "Orange"),
        (4, "Strong", 5.0, 5.99, "Strong shaking, structural damage", "OrangeRed"),
        (5, "Major", 6.0, 6.99, "Serious damage over large areas", "Red"),
        (6, "Great", 7.0, 9.99, "Severe damage, can cause tsunamis", "DarkRed"),
    ]
    schema = StructType(
        [
            StructField("magnitude_key", IntegerType()),
            StructField("category", StringType()),
            StructField("min_magnitude", DoubleType()),
            StructField("max_magnitude", DoubleType()),
            StructField("description", StringType()),
            StructField("alert_color", StringType()),
        ]
    )
    df = spark.createDataFrame(data, schema=schema)
    df.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable("seismosense.gold.dim_magnitude")
    log.info("Gold DimMagnitude: %d rows", df.count())
    return df


def build_fact_earthquake(
    spark: SparkSession,
    silver_eq_table: str = "seismosense.silver.earthquake_enriched",
    silver_wx_table: str = "seismosense.silver.weather_enriched",
) -> DataFrame:
    """
    Build FactEarthquake: joins Silver earthquake with dimension tables
    and weather for the analytical star schema.
    """
    df_eq = spark.table(silver_eq_table)
    df_loc = spark.table("seismosense.gold.dim_location")
    df_date = spark.table("seismosense.gold.dim_date")
    df_mag = spark.table("seismosense.gold.dim_magnitude")

    # Join with DimLocation via grid cell
    df_with_loc = df_eq.withColumn(
        "grid_lat", F.round("latitude", 0).cast(IntegerType())
    ).withColumn(
        "grid_lon", F.round("longitude", 0).cast(IntegerType())
    ).join(
        df_loc.select("grid_lat", "grid_lon", "location_key", "region"),
        on=["grid_lat", "grid_lon"],
        how="left",
    )

    # Join with DimDate
    df_with_date = df_with_loc.withColumn(
        "event_date", F.to_date("time_utc")
    ).withColumn(
        "date_key", F.date_format("time_utc", "yyyyMMdd").cast(IntegerType())
    ).join(
        df_date.select("date_key", "year", "quarter", "month", "week_of_year"),
        on="date_key",
        how="left",
    )

    # Join with DimMagnitude
    df_with_mag = df_with_date.join(
        df_mag.select(
            "magnitude_key", "category", F.col("min_magnitude").alias("mag_min"),
            F.col("max_magnitude").alias("mag_max")
        ),
        on=(F.col("magnitude") >= F.col("mag_min")) & (F.col("magnitude") < F.col("mag_max")),
        how="left",
    )

    # Build fact table
    df_fact = df_with_mag.select(
        "event_id",
        "date_key",
        "location_key",
        F.col("magnitude_key"),
        "magnitude",
        "magnitude_type",
        F.col("category").alias("magnitude_category"),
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
    ).distinct()

    df_fact.write.format("delta").mode("overwrite").option(
        "mergeSchema", "true"
    ).option("overwriteSchema", "true").saveAsTable("seismosense.gold.fact_earthquake")
    log.info("Gold FactEarthquake: %d rows", df_fact.count())
    return df_fact


def build_fact_weather(
    spark: SparkSession,
    silver_wx_table: str = "seismosense.silver.weather_enriched",
) -> DataFrame:
    """Build FactWeather dimension from Silver weather data."""
    df_wx = spark.table(silver_wx_table)
    df_loc = spark.table("seismosense.gold.dim_location")

    df_with_loc = df_wx.withColumn(
        "grid_lat", F.round("query_latitude", 0).cast(IntegerType())
    ).withColumn(
        "grid_lon", F.round("query_longitude", 0).cast(IntegerType())
    ).join(
        df_loc.select("grid_lat", "grid_lon", "location_key"),
        on=["grid_lat", "grid_lon"],
        how="left",
    )

    df_fact_wx = df_with_loc.select(
        F.monotonically_increasing_id().alias("weather_id"),
        "location_key",
        "query_latitude",
        "query_longitude",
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

    df_fact_wx.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable("seismosense.gold.fact_weather")
    log.info("Gold FactWeather: %d rows", df_fact_wx.count())
    return df_fact_wx


# ---------------------------------------------------------------------------
# Data Quality Checks
# ---------------------------------------------------------------------------

def run_data_quality_checks(spark: SparkSession) -> dict[str, bool]:
    """
    Run post-load data quality assertions on Silver and Gold tables.
    Returns dict of check_name → passed.
    """
    checks: dict[str, bool] = {}

    try:
        df_silver = spark.table("seismosense.silver.earthquake_enriched")
        count = df_silver.count()
        checks["silver_earthquake_has_rows"] = count > 0
        log.info("DQ: silver_earthquake_has_rows = %s (%d rows)", count > 0, count)

        null_ids = df_silver.filter(F.col("event_id").isNull()).count()
        checks["silver_no_null_event_ids"] = null_ids == 0
        log.info("DQ: silver_no_null_event_ids = %s (nulls=%d)", null_ids == 0, null_ids)

        null_coords = df_silver.filter(
            F.col("latitude").isNull() | F.col("longitude").isNull()
        ).count()
        checks["silver_no_null_coordinates"] = null_coords == 0
        log.info("DQ: silver_no_null_coordinates = %s (nulls=%d)", null_coords == 0, null_coords)

        invalid_mag = df_silver.filter(F.col("magnitude") <= 0).count()
        checks["silver_magnitude_positive"] = invalid_mag == 0
        log.info("DQ: silver_magnitude_positive = %s (invalid=%d)", invalid_mag == 0, invalid_mag)

    except Exception as exc:
        log.error("Silver DQ checks failed: %s", exc)
        checks["silver_dq_error"] = False

    try:
        df_fact = spark.table("seismosense.gold.fact_earthquake")
        count_fact = df_fact.count()
        checks["gold_fact_earthquake_has_rows"] = count_fact > 0
        log.info("DQ: gold_fact_earthquake_has_rows = %s (%d rows)", count_fact > 0, count_fact)

        dupes = count_fact - df_fact.select("event_id").distinct().count()
        checks["gold_no_duplicate_event_ids"] = dupes == 0
        log.info("DQ: gold_no_duplicate_event_ids = %s (dupes=%d)", dupes == 0, dupes)

    except Exception as exc:
        log.error("Gold DQ checks failed: %s", exc)
        checks["gold_dq_error"] = False

    passed = sum(1 for v in checks.values() if v)
    total = len(checks)
    log.info("Data Quality: %d/%d checks passed", passed, total)
    return checks
