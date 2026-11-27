"""
pipeline.py — End-to-end SeismoSense orchestration pipeline.

Runs:
  1. Data ingestion (USGS + Open-Meteo)
  2. 3NF normalization (SQLite/Postgres)
  3. Medallion ETL (Bronze → Silver → Gold via PySpark + Delta Lake)
  4. Data quality checks

Designed to be idempotent and safe to rerun.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE_DIR / "src"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(BASE_DIR / "logs" / "pipeline.log", encoding="utf-8"),
    ],
)
log = logging.getLogger("seismosense.pipeline")

# Ensure logs dir exists
(BASE_DIR / "logs").mkdir(exist_ok=True)


def _banner(msg: str) -> None:
    log.info("=" * 70)
    log.info(msg)
    log.info("=" * 70)


def run_pipeline(
    start_date: str | None = None,
    end_date: str | None = None,
    min_magnitude: float = 2.5,
    limit: int = 100,
    max_weather_locations: int = 50,
    skip_spark: bool = False,
) -> dict:
    """
    Full end-to-end pipeline run. Returns execution summary dict.

    Parameters
    ----------
    start_date            : YYYY-MM-DD (defaults to env var or 2024-01-01)
    end_date              : YYYY-MM-DD (defaults to today)
    min_magnitude         : minimum earthquake magnitude
    limit                 : max USGS events to fetch
    max_weather_locations : max weather API calls
    skip_spark            : skip PySpark medallion ETL (use when no Spark available)
    """
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    pipeline_start = time.time()
    summary: dict = {
        "pipeline_run_id": run_id,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "steps": {},
    }

    _banner(f"SeismoSense Pipeline START — Run ID: {run_id}")

    # -------------------------------------------------------------------
    # STEP 1: Ingestion
    # -------------------------------------------------------------------
    _banner("STEP 1/4 — Data Ingestion (USGS + Open-Meteo)")
    try:
        from ingest import run_ingestion

        ingest_result = run_ingestion(
            start_date=start_date or os.getenv("INGEST_START_DATE", "2024-01-01"),
            end_date=end_date or datetime.now(timezone.utc).strftime("%Y-%m-%d"),
            min_magnitude=min_magnitude,
            limit=limit,
            max_weather_locations=max_weather_locations,
        )
        summary["steps"]["ingestion"] = {
            "status": "success" if "usgs_error" not in ingest_result else "partial",
            **ingest_result,
        }
        usgs_file = ingest_result.get("usgs_file")
        weather_file = ingest_result.get("weather_file")
        log.info("Ingestion complete — %s", ingest_result)
    except Exception as exc:
        log.error("Ingestion step failed: %s", exc, exc_info=True)
        summary["steps"]["ingestion"] = {"status": "error", "error": str(exc)}
        usgs_file = None
        weather_file = None

    # -------------------------------------------------------------------
    # STEP 2: Normalization (3NF relational DB)
    # -------------------------------------------------------------------
    _banner("STEP 2/4 — Normalize into 3NF Relational Schema")
    if usgs_file:
        try:
            from normalize import normalize_landing_zone

            norm_result = normalize_landing_zone(usgs_file, weather_file)
            summary["steps"]["normalization"] = {"status": "success", **norm_result}
            log.info("Normalization complete — %s", norm_result)
        except Exception as exc:
            log.error("Normalization step failed: %s", exc, exc_info=True)
            summary["steps"]["normalization"] = {"status": "error", "error": str(exc)}
    else:
        log.warning("Skipping normalization — no USGS file available")
        summary["steps"]["normalization"] = {"status": "skipped"}

    # -------------------------------------------------------------------
    # STEP 3: Medallion ETL (Bronze -> Silver -> Gold)
    # -------------------------------------------------------------------
    _banner("STEP 3/4 - Medallion Architecture (Bronze -> Silver -> Gold)")
    if skip_spark:
        log.warning("Skipping Spark medallion ETL (--skip-spark flag set)")
        summary["steps"]["medallion_etl"] = {"status": "skipped"}
    elif usgs_file:
        try:
            from transformations import (
                get_spark,
                load_bronze_earthquakes,
                load_bronze_weather,
                parse_earthquake_bronze,
                parse_weather_bronze,
                build_dim_date,
                build_dim_location,
                build_dim_magnitude,
                build_fact_earthquake,
                build_fact_weather,
            )

            spark = get_spark("SeismoSense", str(BASE_DIR / "delta_tables"))

            # Catalog setup: use default if Unity Catalog not available
            try:
                spark.sql("CREATE DATABASE IF NOT EXISTS seismosense")
                spark.sql("CREATE DATABASE IF NOT EXISTS seismosense.bronze")
                spark.sql("CREATE DATABASE IF NOT EXISTS seismosense.silver")
                spark.sql("CREATE DATABASE IF NOT EXISTS seismosense.gold")
            except Exception:
                # Databricks Free Edition / serverless may manage namespaces differently
                spark.sql("CREATE DATABASE IF NOT EXISTS bronze_db")
                spark.sql("CREATE DATABASE IF NOT EXISTS silver_db")
                spark.sql("CREATE DATABASE IF NOT EXISTS gold_db")

            # Bronze
            log.info("Loading Bronze layer...")
            bronze_eq = load_bronze_earthquakes(spark, usgs_file, pipeline_run_id=run_id)
            bronze_wx = None
            if weather_file:
                bronze_wx = load_bronze_weather(spark, weather_file, pipeline_run_id=run_id)

            # Silver
            log.info("Transforming Silver layer...")
            silver_eq = parse_earthquake_bronze(spark)
            silver_wx = None
            if weather_file:
                silver_wx = parse_weather_bronze(spark)

            # Gold
            log.info("Building Gold star schema...")
            build_dim_date(spark)
            build_dim_location(spark)
            build_dim_magnitude(spark)
            build_fact_earthquake(spark)
            if weather_file:
                build_fact_weather(spark)

            spark.stop()

            summary["steps"]["medallion_etl"] = {
                "status": "success",
                "bronze_earthquake_rows": bronze_eq.count() if bronze_eq is not None else 0,
                "bronze_weather_rows": bronze_wx.count() if bronze_wx is not None else 0,
                "silver_earthquake_rows": silver_eq.count() if silver_eq is not None else 0,
            }
        except Exception as exc:
            log.error("Medallion ETL failed: %s", exc, exc_info=True)
            summary["steps"]["medallion_etl"] = {"status": "error", "error": str(exc)}
    else:
        log.warning("Skipping medallion ETL — no USGS file available")
        summary["steps"]["medallion_etl"] = {"status": "skipped"}

    # -------------------------------------------------------------------
    # STEP 4: Data Quality Checks
    # -------------------------------------------------------------------
    _banner("STEP 4/4 — Data Quality Checks")
    if not skip_spark and usgs_file and summary["steps"].get("medallion_etl", {}).get("status") == "success":
        try:
            from transformations import get_spark, run_data_quality_checks

            spark2 = get_spark("SeismoSense-DQ")
            dq_results = run_data_quality_checks(spark2)
            spark2.stop()
            passed = sum(1 for v in dq_results.values() if v)
            summary["steps"]["data_quality"] = {
                "status": "success" if all(dq_results.values()) else "warnings",
                "checks_passed": passed,
                "checks_total": len(dq_results),
                "details": dq_results,
            }
        except Exception as exc:
            log.error("Data quality checks failed: %s", exc)
            summary["steps"]["data_quality"] = {"status": "error", "error": str(exc)}
    else:
        summary["steps"]["data_quality"] = {"status": "skipped"}

    # -------------------------------------------------------------------
    # Final summary
    # -------------------------------------------------------------------
    elapsed = time.time() - pipeline_start
    summary["elapsed_seconds"] = round(elapsed, 2)
    summary["finished_at"] = datetime.now(timezone.utc).isoformat()

    all_ok = all(
        s.get("status") in ("success", "skipped", "partial", "warnings")
        for s in summary["steps"].values()
    )
    summary["overall_status"] = "success" if all_ok else "failed"

    _banner(f"SeismoSense Pipeline COMPLETE - {summary['overall_status']} in {elapsed:.1f}s")
    log.info("Summary:\n%s", json.dumps(summary, indent=2, default=str))

    # Save run summary
    summary_path = BASE_DIR / "logs" / f"pipeline_run_{run_id}.json"
    with open(summary_path, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2, default=str)
    log.info("Run summary saved -> %s", summary_path)

    return summary


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="SeismoSense End-to-End Pipeline")
    parser.add_argument("--start-date", default=None)
    parser.add_argument("--end-date", default=None)
    parser.add_argument("--min-magnitude", type=float, default=2.5)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--max-weather-locations", type=int, default=50)
    parser.add_argument("--skip-spark", action="store_true", help="Skip PySpark ETL")
    args = parser.parse_args()

    result = run_pipeline(
        start_date=args.start_date,
        end_date=args.end_date,
        min_magnitude=args.min_magnitude,
        limit=args.limit,
        max_weather_locations=args.max_weather_locations,
        skip_spark=args.skip_spark,
    )
    print(json.dumps(result, indent=2, default=str))
    sys.exit(0 if result["overall_status"] in ("success", "partial") else 1)
