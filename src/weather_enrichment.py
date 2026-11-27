"""
weather_enrichment.py — Joins USGS earthquake features with Open-Meteo weather
records. Provides lookup functions used by the normalize and transformation
steps.
"""

from __future__ import annotations

import json
import logging
import math
from pathlib import Path
from typing import Any

log = logging.getLogger("seismosense.weather_enrichment")


# ---------------------------------------------------------------------------
# WMO Weather Code → human-readable description mapping
# ---------------------------------------------------------------------------
WMO_CODE_MAP: dict[int, str] = {
    0: "Clear sky",
    1: "Mainly clear",
    2: "Partly cloudy",
    3: "Overcast",
    45: "Foggy",
    48: "Depositing rime fog",
    51: "Light drizzle",
    53: "Moderate drizzle",
    55: "Dense drizzle",
    61: "Slight rain",
    63: "Moderate rain",
    65: "Heavy rain",
    71: "Slight snow fall",
    73: "Moderate snow fall",
    75: "Heavy snow fall",
    80: "Slight rain showers",
    81: "Moderate rain showers",
    82: "Violent rain showers",
    95: "Thunderstorm",
    96: "Thunderstorm with slight hail",
    99: "Thunderstorm with heavy hail",
}


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Return great-circle distance in km between two points."""
    R = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def build_weather_index(
    weather_records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """
    Build a spatial index list from raw Open-Meteo records.
    Each entry stores lat/lon and the parsed current-weather fields.
    """
    index = []
    for rec in weather_records:
        lat = rec.get("latitude") or rec.get("_query_latitude")
        lon = rec.get("longitude") or rec.get("_query_longitude")
        current = rec.get("current", {})
        if lat is None or lon is None:
            continue
        index.append(
            {
                "lat": float(lat),
                "lon": float(lon),
                "temperature_2m": current.get("temperature_2m"),
                "relative_humidity_2m": current.get("relative_humidity_2m"),
                "wind_speed_10m": current.get("wind_speed_10m"),
                "wind_direction_10m": current.get("wind_direction_10m"),
                "precipitation": current.get("precipitation"),
                "weather_code": current.get("weather_code"),
                "surface_pressure": current.get("surface_pressure"),
                "weather_description": WMO_CODE_MAP.get(
                    int(current.get("weather_code", -1)), "Unknown"
                ),
                "fetched_at": rec.get("_fetched_at"),
            }
        )
    log.debug("Weather index built with %d entries", len(index))
    return index


def find_nearest_weather(
    lat: float,
    lon: float,
    weather_index: list[dict[str, Any]],
    max_distance_km: float = 500.0,
) -> dict[str, Any] | None:
    """
    Find the nearest weather record within max_distance_km.

    Returns the matched record or None if nothing within range.
    """
    best: dict[str, Any] | None = None
    best_dist = float("inf")
    for entry in weather_index:
        dist = _haversine_km(lat, lon, entry["lat"], entry["lon"])
        if dist < best_dist:
            best_dist = dist
            best = entry
    if best is None or best_dist > max_distance_km:
        return None
    result = dict(best)
    result["_match_distance_km"] = round(best_dist, 2)
    return result


def enrich_earthquakes(
    features: list[dict[str, Any]],
    weather_index: list[dict[str, Any]],
    max_distance_km: float = 500.0,
) -> list[dict[str, Any]]:
    """
    Join earthquake features with nearest weather record.

    Returns list of enriched earthquake dicts ready for Silver layer.
    """
    enriched = []
    matched = unmatched = 0
    for feat in features:
        geom = feat.get("geometry") or {}
        coords = geom.get("coordinates", [])
        props = feat.get("properties", {})
        if len(coords) >= 2:
            lon, lat = coords[0], coords[1]
            depth = coords[2] if len(coords) > 2 else None
        else:
            lon = lat = depth = None

        weather = None
        if lat is not None and lon is not None:
            weather = find_nearest_weather(lat, lon, weather_index, max_distance_km)

        if weather:
            matched += 1
        else:
            unmatched += 1

        enriched.append(
            {
                "event_id": feat.get("id"),
                "magnitude": props.get("mag"),
                "magnitude_type": props.get("magType"),
                "place": props.get("place"),
                "time_epoch_ms": props.get("time"),
                "updated_epoch_ms": props.get("updated"),
                "tz_offset_min": props.get("tz"),
                "url": props.get("url"),
                "detail_url": props.get("detail"),
                "felt": props.get("felt"),
                "cdi": props.get("cdi"),
                "mmi": props.get("mmi"),
                "alert": props.get("alert"),
                "status": props.get("status"),
                "tsunami": props.get("tsunami"),
                "sig": props.get("sig"),
                "net": props.get("net"),
                "code": props.get("code"),
                "nst": props.get("nst"),
                "dmin": props.get("dmin"),
                "rms": props.get("rms"),
                "gap": props.get("gap"),
                "mag_type": props.get("magType"),
                "event_type": props.get("type"),
                "title": props.get("title"),
                "latitude": lat,
                "longitude": lon,
                "depth_km": depth,
                "weather": weather,
            }
        )

    log.info(
        "Enrichment complete — %d matched weather, %d unmatched", matched, unmatched
    )
    return enriched


def load_weather_file(path: str | Path) -> list[dict[str, Any]]:
    """Load a weather JSON file from disk."""
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def load_usgs_file(path: str | Path) -> dict[str, Any]:
    """Load a USGS GeoJSON file from disk."""
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)
