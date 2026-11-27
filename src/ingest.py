# SeismoSense — Source Ingestion Module
# USGS Earthquake & Open-Meteo Weather API ingestion with full error handling

"""
ingest.py — Fetches live earthquake events from USGS GeoJSON API and weather
data from Open-Meteo for each unique earthquake coordinate.

Features:
  - Configurable API URLs, date ranges, event limits via CLI or env vars
  - Exponential backoff retries (tenacity)
  - HTTP status handling & exception handling
  - Rate-limit awareness (Retry-After header)
  - Timestamped logging (colorlog)
  - Saves original unmodified API responses to landing_zone/
  - Weather batching: deduplicated coordinates to minimise API calls
"""

import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import colorlog
import requests
from dotenv import load_dotenv
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    before_sleep_log,
    RetryError,
)

# ---------------------------------------------------------------------------
# Environment & Configuration
# ---------------------------------------------------------------------------
load_dotenv()

BASE_DIR = Path(__file__).resolve().parent.parent
LANDING_USGS = BASE_DIR / "landing_zone" / "usgs"
LANDING_WEATHER = BASE_DIR / "landing_zone" / "weather"
LANDING_USGS.mkdir(parents=True, exist_ok=True)
LANDING_WEATHER.mkdir(parents=True, exist_ok=True)

USGS_API_URL = os.getenv(
    "USGS_API_URL",
    "https://earthquake.usgs.gov/fdsnws/event/1/query",
)
OPEN_METEO_URL = os.getenv(
    "OPEN_METEO_URL",
    "https://api.open-meteo.com/v1/forecast",
)

DEFAULT_START_DATE = os.getenv("INGEST_START_DATE", "2024-01-01")
DEFAULT_END_DATE = os.getenv(
    "INGEST_END_DATE",
    datetime.now(timezone.utc).strftime("%Y-%m-%d"),
)
DEFAULT_MIN_MAG = float(os.getenv("INGEST_MIN_MAG", "2.5"))
DEFAULT_LIMIT = int(os.getenv("INGEST_LIMIT", "100"))

REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "30"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "5"))

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
def _setup_logger(name: str = "seismosense.ingest") -> logging.Logger:
    """Configure coloured, timestamped logger."""
    handler = colorlog.StreamHandler(sys.stdout)
    handler.setFormatter(
        colorlog.ColoredFormatter(
            "%(log_color)s%(asctime)s [%(levelname)s] %(name)s — %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
            log_colors={
                "DEBUG": "cyan",
                "INFO": "green",
                "WARNING": "yellow",
                "ERROR": "red",
                "CRITICAL": "bold_red",
            },
        )
    )
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    if not logger.handlers:
        logger.addHandler(handler)
    # Also write to file
    log_file = BASE_DIR / "logs" / "ingest.log"
    log_file.parent.mkdir(parents=True, exist_ok=True)
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(name)s — %(message)s")
    )
    logger.addHandler(fh)
    return logger


log = _setup_logger()

# ---------------------------------------------------------------------------
# Retry helpers
# ---------------------------------------------------------------------------

class RateLimitError(Exception):
    """Raised when API returns HTTP 429."""
    def __init__(self, retry_after: int = 60):
        self.retry_after = retry_after
        super().__init__(f"Rate limited — retry after {retry_after}s")


def _handle_rate_limit(response: requests.Response) -> None:
    """Parse Retry-After header and sleep accordingly."""
    retry_after = int(response.headers.get("Retry-After", 60))
    log.warning("Rate limit hit — sleeping %ds (Retry-After header)", retry_after)
    time.sleep(retry_after)


def _check_response(response: requests.Response, context: str) -> None:
    """Validate HTTP response; raise appropriate exceptions."""
    if response.status_code == 429:
        _handle_rate_limit(response)
        raise RateLimitError(int(response.headers.get("Retry-After", 60)))
    if response.status_code == 204:
        log.warning("%s — HTTP 204 No Content", context)
        return
    if response.status_code >= 500:
        log.error("%s — Server error %d", context, response.status_code)
        response.raise_for_status()
    if response.status_code >= 400:
        log.error(
            "%s — Client error %d: %s", context, response.status_code, response.text[:200]
        )
        response.raise_for_status()


# ---------------------------------------------------------------------------
# USGS Earthquake ingestion
# ---------------------------------------------------------------------------

@retry(
    retry=retry_if_exception_type((requests.exceptions.RequestException, RateLimitError)),
    stop=stop_after_attempt(MAX_RETRIES),
    wait=wait_exponential(multiplier=1, min=2, max=60),
    before_sleep=before_sleep_log(log, logging.WARNING),
    reraise=True,
)
def fetch_usgs_earthquakes(
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE,
    min_magnitude: float = DEFAULT_MIN_MAG,
    limit: int = DEFAULT_LIMIT,
    api_url: str = USGS_API_URL,
) -> dict[str, Any]:
    """
    Fetch earthquake events from the USGS FDSNWS GeoJSON API.

    Parameters
    ----------
    start_date : str  — ISO date string (YYYY-MM-DD)
    end_date   : str  — ISO date string (YYYY-MM-DD)
    min_magnitude : float — minimum magnitude filter
    limit      : int  — max number of events
    api_url    : str  — base USGS API URL

    Returns
    -------
    dict — raw GeoJSON FeatureCollection
    """
    params = {
        "format": "geojson",
        "starttime": start_date,
        "endtime": end_date,
        "minmagnitude": min_magnitude,
        "limit": limit,
        "orderby": "time",
    }
    log.info(
        "Fetching USGS earthquakes — start=%s end=%s minMag=%.1f limit=%d",
        start_date, end_date, min_magnitude, limit,
    )
    response = requests.get(api_url, params=params, timeout=REQUEST_TIMEOUT)
    _check_response(response, "USGS")

    data = response.json()
    count = data.get("metadata", {}).get("count", "?")
    log.info("USGS returned %s earthquake features", count)
    return data


def save_usgs_response(data: dict[str, Any]) -> Path:
    """Persist unmodified USGS GeoJSON to landing_zone/usgs/."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    filename = f"earthquakes_{ts}.geojson"
    filepath = LANDING_USGS / filename
    with open(filepath, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2)
    log.info("Saved raw USGS response -> %s (%d bytes)", filepath, filepath.stat().st_size)
    return filepath


# ---------------------------------------------------------------------------
# Open-Meteo Weather ingestion
# ---------------------------------------------------------------------------

@retry(
    retry=retry_if_exception_type((requests.exceptions.RequestException, RateLimitError)),
    stop=stop_after_attempt(MAX_RETRIES),
    wait=wait_exponential(multiplier=1, min=2, max=60),
    before_sleep=before_sleep_log(log, logging.WARNING),
    reraise=True,
)
def fetch_weather_for_location(
    latitude: float,
    longitude: float,
    api_url: str = OPEN_METEO_URL,
) -> dict[str, Any]:
    """
    Fetch current-day weather for a geographic coordinate via Open-Meteo.

    Uses the free Open-Meteo API — no credentials required.
    """
    params = {
        "latitude": round(latitude, 4),
        "longitude": round(longitude, 4),
        "current": [
            "temperature_2m",
            "relative_humidity_2m",
            "wind_speed_10m",
            "wind_direction_10m",
            "precipitation",
            "weather_code",
            "surface_pressure",
        ],
        "hourly": "temperature_2m",
        "forecast_days": 1,
        "timezone": "UTC",
    }
    log.debug("Fetching weather lat=%.4f lon=%.4f", latitude, longitude)
    response = requests.get(api_url, params=params, timeout=REQUEST_TIMEOUT)
    _check_response(response, f"Open-Meteo lat={latitude:.4f} lon={longitude:.4f}")

    data = response.json()
    # Annotate with coordinates for traceability
    data["_query_latitude"] = latitude
    data["_query_longitude"] = longitude
    data["_fetched_at"] = datetime.now(timezone.utc).isoformat()
    return data


def extract_unique_coordinates(usgs_data: dict[str, Any]) -> list[tuple[float, float]]:
    """
    Deduplicate earthquake coordinates to 1-degree grid cells.
    Minimises Open-Meteo calls while preserving geographic diversity.
    """
    seen: set[tuple[int, int]] = set()
    unique: list[tuple[float, float]] = []
    for feature in usgs_data.get("features", []):
        geom = feature.get("geometry") or {}
        coords = geom.get("coordinates", [None, None])
        if coords and coords[0] is not None and coords[1] is not None:
            lon, lat = coords[0], coords[1]
            # Round to 1-degree cell for deduplication
            cell = (round(lat), round(lon))
            if cell not in seen:
                seen.add(cell)
                unique.append((float(lat), float(lon)))
    log.info(
        "Extracted %d unique 1°-grid coordinate cells from %d features",
        len(unique),
        len(usgs_data.get("features", [])),
    )
    return unique


def ingest_weather_data(
    coordinates: list[tuple[float, float]],
    max_locations: int = 50,
    sleep_between: float = 0.2,
) -> list[dict[str, Any]]:
    """
    Fetch weather for a list of (lat, lon) pairs with batching and rate control.

    Parameters
    ----------
    coordinates   : list of (lat, lon) tuples
    max_locations : cap on API calls per run (avoid quota exhaustion)
    sleep_between : seconds between requests

    Returns
    -------
    list of raw Open-Meteo response dicts
    """
    results: list[dict[str, Any]] = []
    sampled = coordinates[:max_locations]
    log.info("Fetching weather for %d locations (capped at %d)", len(sampled), max_locations)

    for idx, (lat, lon) in enumerate(sampled, start=1):
        try:
            weather = fetch_weather_for_location(lat, lon)
            results.append(weather)
            log.debug("[%d/%d] Weather OK lat=%.4f lon=%.4f", idx, len(sampled), lat, lon)
        except RetryError as exc:
            log.error("Skipping lat=%.4f lon=%.4f after retries exhausted: %s", lat, lon, exc)
        except Exception as exc:  # noqa: BLE001
            log.error("Unexpected error for lat=%.4f lon=%.4f: %s", lat, lon, exc)
        finally:
            if idx < len(sampled):
                time.sleep(sleep_between)

    log.info("Weather ingestion complete — %d/%d locations succeeded", len(results), len(sampled))
    return results


def save_weather_responses(weather_records: list[dict[str, Any]]) -> Path:
    """Persist unmodified weather API responses as a single JSON array."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    filename = f"weather_{ts}.json"
    filepath = LANDING_WEATHER / filename
    with open(filepath, "w", encoding="utf-8") as fh:
        json.dump(weather_records, fh, ensure_ascii=False, indent=2)
    log.info(
        "Saved raw weather responses -> %s (%d bytes)", filepath, filepath.stat().st_size
    )
    return filepath


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------

def validate_usgs_response(data: dict[str, Any]) -> bool:
    """Basic structural validation of USGS GeoJSON response."""
    if data.get("type") != "FeatureCollection":
        log.error("Invalid USGS response — missing FeatureCollection type")
        return False
    features = data.get("features", [])
    if not features:
        log.warning("USGS response contains 0 features")
        return True  # Valid but empty
    sample = features[0]
    required_keys = {"type", "properties", "geometry", "id"}
    missing = required_keys - set(sample.keys())
    if missing:
        log.error("USGS feature missing required keys: %s", missing)
        return False
    log.info("USGS response validated — %d features pass structural check", len(features))
    return True


def validate_weather_response(data: dict[str, Any]) -> bool:
    """Basic structural validation of Open-Meteo response."""
    if "current" not in data and "hourly" not in data:
        log.error("Invalid Open-Meteo response — no 'current' or 'hourly' key")
        return False
    return True


# ---------------------------------------------------------------------------
# Top-level pipeline entry point
# ---------------------------------------------------------------------------

def run_ingestion(
    start_date: str = DEFAULT_START_DATE,
    end_date: str = DEFAULT_END_DATE,
    min_magnitude: float = DEFAULT_MIN_MAG,
    limit: int = DEFAULT_LIMIT,
    max_weather_locations: int = 50,
) -> dict[str, Any]:
    """
    Execute the full ingestion pipeline:
    1. Fetch USGS earthquakes
    2. Validate and persist raw GeoJSON
    3. Extract unique coordinates
    4. Fetch weather for each unique location
    5. Persist raw weather responses

    Returns summary dict with file paths and counts.
    """
    log.info("=" * 60)
    log.info("SeismoSense Ingestion Pipeline — START")
    log.info("=" * 60)
    start_ts = time.time()
    summary: dict[str, Any] = {}

    # --- Step 1: USGS Earthquakes ---
    try:
        usgs_data = fetch_usgs_earthquakes(
            start_date=start_date,
            end_date=end_date,
            min_magnitude=min_magnitude,
            limit=limit,
        )
        if not validate_usgs_response(usgs_data):
            raise ValueError("USGS response failed validation")
        usgs_path = save_usgs_response(usgs_data)
        summary["usgs_file"] = str(usgs_path)
        summary["usgs_feature_count"] = len(usgs_data.get("features", []))
    except RetryError as exc:
        log.critical("USGS ingestion failed after %d retries: %s", MAX_RETRIES, exc)
        summary["usgs_error"] = str(exc)
        return summary
    except Exception as exc:  # noqa: BLE001
        log.critical("USGS ingestion failed: %s", exc)
        summary["usgs_error"] = str(exc)
        return summary

    # --- Step 2: Weather enrichment ---
    try:
        coordinates = extract_unique_coordinates(usgs_data)
        weather_records = ingest_weather_data(
            coordinates, max_locations=max_weather_locations
        )
        invalid_count = 0
        valid_weather = []
        for wr in weather_records:
            if validate_weather_response(wr):
                valid_weather.append(wr)
            else:
                invalid_count += 1
        if invalid_count:
            log.warning("Discarded %d invalid weather responses", invalid_count)

        weather_path = save_weather_responses(valid_weather)
        summary["weather_file"] = str(weather_path)
        summary["weather_location_count"] = len(valid_weather)
    except Exception as exc:  # noqa: BLE001
        log.error("Weather ingestion failed: %s", exc)
        summary["weather_error"] = str(exc)

    elapsed = time.time() - start_ts
    summary["elapsed_seconds"] = round(elapsed, 2)
    log.info("=" * 60)
    log.info("SeismoSense Ingestion Pipeline — DONE in %.2fs", elapsed)
    log.info("Summary: %s", json.dumps(summary, default=str))
    log.info("=" * 60)
    return summary


# ---------------------------------------------------------------------------
# CLI entrypoint
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="SeismoSense — Earthquake & Weather Ingestion")
    parser.add_argument("--start-date", default=DEFAULT_START_DATE, help="YYYY-MM-DD")
    parser.add_argument("--end-date", default=DEFAULT_END_DATE, help="YYYY-MM-DD")
    parser.add_argument("--min-magnitude", type=float, default=DEFAULT_MIN_MAG)
    parser.add_argument("--limit", type=int, default=DEFAULT_LIMIT)
    parser.add_argument("--max-weather-locations", type=int, default=50)
    args = parser.parse_args()

    result = run_ingestion(
        start_date=args.start_date,
        end_date=args.end_date,
        min_magnitude=args.min_magnitude,
        limit=args.limit,
        max_weather_locations=args.max_weather_locations,
    )
    print(json.dumps(result, indent=2, default=str))
