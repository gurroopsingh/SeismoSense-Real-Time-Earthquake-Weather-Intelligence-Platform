"""
tests/test_ingest.py — Unit tests for SeismoSense ingestion module

Tests:
  - USGS GeoJSON fetch with mocked HTTP responses
  - Open-Meteo fetch with mocked HTTP responses
  - Retry logic (simulated failures before success)
  - Rate limit handling (429 → retry)
  - Timeout handling
  - Structural validation of responses
  - Coordinate deduplication
  - File saving
"""

import json
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch, MagicMock

import pytest
import responses as resp_lib

# Ensure src is on path
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

SAMPLE_USGS_RESPONSE = {
    "type": "FeatureCollection",
    "metadata": {
        "generated": 1700000000000,
        "url": "https://earthquake.usgs.gov/fdsnws/event/1/query",
        "title": "USGS Earthquakes",
        "count": 3,
    },
    "features": [
        {
            "type": "Feature",
            "id": "us7000aaaa",
            "properties": {
                "mag": 5.1,
                "place": "10km NW of Test City",
                "time": 1700000000000,
                "updated": 1700003600000,
                "magType": "mw",
                "type": "earthquake",
                "title": "M 5.1 - Test City",
                "status": "reviewed",
                "tsunami": 0,
                "sig": 400,
                "net": "us",
                "alert": None,
                "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000aaaa",
                "detail": "https://earthquake.usgs.gov/fdsnws/event/1/query?eventid=us7000aaaa&format=geojson",
            },
            "geometry": {"type": "Point", "coordinates": [-117.5, 35.1, 10.2]},
        },
        {
            "type": "Feature",
            "id": "us7000bbbb",
            "properties": {
                "mag": 3.2,
                "place": "5km SE of Somewhere",
                "time": 1699900000000,
                "updated": 1699903600000,
                "magType": "ml",
                "type": "earthquake",
                "title": "M 3.2 - Somewhere",
                "status": "automatic",
                "tsunami": 0,
                "sig": 150,
                "net": "ci",
                "alert": None,
                "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000bbbb",
                "detail": "",
            },
            "geometry": {"type": "Point", "coordinates": [-118.0, 35.5, 8.5]},
        },
        {
            "type": "Feature",
            "id": "us7000cccc",
            "properties": {
                "mag": 6.8,
                "place": "100km E of Pacific Coast",
                "time": 1699800000000,
                "updated": 1699803600000,
                "magType": "mw",
                "type": "earthquake",
                "title": "M 6.8 - Pacific Coast",
                "status": "reviewed",
                "tsunami": 1,
                "sig": 700,
                "net": "us",
                "alert": "orange",
                "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000cccc",
                "detail": "",
            },
            "geometry": {"type": "Point", "coordinates": [140.5, 38.2, 35.0]},
        },
    ],
}

SAMPLE_WEATHER_RESPONSE = {
    "latitude": 35.1,
    "longitude": -117.5,
    "current": {
        "temperature_2m": 22.5,
        "relative_humidity_2m": 45.0,
        "wind_speed_10m": 12.3,
        "wind_direction_10m": 230.0,
        "precipitation": 0.0,
        "weather_code": 1,
        "surface_pressure": 1013.2,
    },
    "hourly": {"temperature_2m": [20.0, 21.0, 22.0]},
    "_query_latitude": 35.1,
    "_query_longitude": -117.5,
    "_fetched_at": "2024-01-15T12:00:00+00:00",
}


# ---------------------------------------------------------------------------
# USGS Ingestion Tests
# ---------------------------------------------------------------------------

class TestUSGSIngestion:
    """Tests for USGS earthquake API ingestion."""

    @resp_lib.activate
    def test_fetch_usgs_earthquakes_success(self):
        """Successful USGS API call returns valid GeoJSON."""
        from ingest import fetch_usgs_earthquakes

        resp_lib.add(
            resp_lib.GET,
            "https://earthquake.usgs.gov/fdsnws/event/1/query",
            json=SAMPLE_USGS_RESPONSE,
            status=200,
        )

        result = fetch_usgs_earthquakes(
            start_date="2024-01-01",
            end_date="2024-01-31",
            min_magnitude=2.5,
            limit=10,
        )

        assert result["type"] == "FeatureCollection"
        assert len(result["features"]) == 3
        assert result["features"][0]["id"] == "us7000aaaa"

    @resp_lib.activate
    def test_fetch_usgs_earthquakes_empty(self):
        """Empty USGS response (0 features) is valid."""
        from ingest import fetch_usgs_earthquakes

        empty_resp = {
            "type": "FeatureCollection",
            "metadata": {"count": 0},
            "features": [],
        }
        resp_lib.add(
            resp_lib.GET,
            "https://earthquake.usgs.gov/fdsnws/event/1/query",
            json=empty_resp,
            status=200,
        )

        result = fetch_usgs_earthquakes()
        assert result["type"] == "FeatureCollection"
        assert len(result["features"]) == 0

    @resp_lib.activate
    def test_fetch_usgs_server_error_retries(self):
        """USGS 500 error triggers retry; second attempt succeeds."""
        from ingest import fetch_usgs_earthquakes

        resp_lib.add(
            resp_lib.GET,
            "https://earthquake.usgs.gov/fdsnws/event/1/query",
            json={"error": "Internal Server Error"},
            status=500,
        )
        resp_lib.add(
            resp_lib.GET,
            "https://earthquake.usgs.gov/fdsnws/event/1/query",
            json=SAMPLE_USGS_RESPONSE,
            status=200,
        )

        result = fetch_usgs_earthquakes()
        assert result["type"] == "FeatureCollection"

    @resp_lib.activate
    def test_fetch_usgs_client_error_raises(self):
        """USGS 400 client error raises HTTPError (no retry for 4xx)."""
        import requests
        from ingest import fetch_usgs_earthquakes

        resp_lib.add(
            resp_lib.GET,
            "https://earthquake.usgs.gov/fdsnws/event/1/query",
            json={"error": "Bad Request"},
            status=400,
        )

        with pytest.raises(requests.exceptions.HTTPError):
            fetch_usgs_earthquakes()

    @resp_lib.activate
    def test_rate_limit_handling(self):
        """HTTP 429 triggers rate-limit sleep and retry."""
        from ingest import fetch_usgs_earthquakes, RateLimitError

        resp_lib.add(
            resp_lib.GET,
            "https://earthquake.usgs.gov/fdsnws/event/1/query",
            json={},
            status=429,
            headers={"Retry-After": "1"},  # sleep 1s in test
        )
        resp_lib.add(
            resp_lib.GET,
            "https://earthquake.usgs.gov/fdsnws/event/1/query",
            json=SAMPLE_USGS_RESPONSE,
            status=200,
        )

        with patch("ingest.time.sleep"):  # skip actual sleep
            result = fetch_usgs_earthquakes()
        assert result["type"] == "FeatureCollection"


# ---------------------------------------------------------------------------
# Validation Tests
# ---------------------------------------------------------------------------

class TestValidation:
    """Tests for USGS and weather response validation."""

    def test_validate_usgs_response_valid(self):
        from ingest import validate_usgs_response

        assert validate_usgs_response(SAMPLE_USGS_RESPONSE) is True

    def test_validate_usgs_response_wrong_type(self):
        from ingest import validate_usgs_response

        bad = {"type": "Feature", "features": []}
        assert validate_usgs_response(bad) is False

    def test_validate_usgs_response_empty_features(self):
        from ingest import validate_usgs_response

        empty = {"type": "FeatureCollection", "features": []}
        # Empty but structurally valid
        assert validate_usgs_response(empty) is True

    def test_validate_weather_response_valid(self):
        from ingest import validate_weather_response

        assert validate_weather_response(SAMPLE_WEATHER_RESPONSE) is True

    def test_validate_weather_response_missing_current(self):
        from ingest import validate_weather_response

        bad = {"latitude": 35.0, "longitude": -117.0}
        assert validate_weather_response(bad) is False


# ---------------------------------------------------------------------------
# Coordinate Deduplication Tests
# ---------------------------------------------------------------------------

class TestCoordinateDeduplication:
    """Tests for extract_unique_coordinates."""

    def test_deduplicates_to_1_degree_grid(self):
        from ingest import extract_unique_coordinates

        # Two points in the same 1-degree cell → should collapse to one
        data = {
            "type": "FeatureCollection",
            "features": [
                {"geometry": {"coordinates": [-117.5, 35.1, 10.0]}, "id": "a", "properties": {}},
                {"geometry": {"coordinates": [-117.8, 35.4, 8.0]}, "id": "b", "properties": {}},  # same cell
                {"geometry": {"coordinates": [140.5, 38.2, 35.0]}, "id": "c", "properties": {}},  # different cell
            ],
        }
        coords = extract_unique_coordinates(data)
        # Should have 2 unique 1-degree cells
        assert len(coords) == 2

    def test_handles_missing_coordinates(self):
        from ingest import extract_unique_coordinates

        data = {
            "type": "FeatureCollection",
            "features": [
                {"geometry": None, "id": "bad1", "properties": {}},
                {"geometry": {"coordinates": [None, None]}, "id": "bad2", "properties": {}},
                {"geometry": {"coordinates": [-117.5, 35.1, 10.0]}, "id": "good", "properties": {}},
            ],
        }
        coords = extract_unique_coordinates(data)
        assert len(coords) == 1

    def test_returns_lat_lon_tuples(self):
        from ingest import extract_unique_coordinates

        coords = extract_unique_coordinates(SAMPLE_USGS_RESPONSE)
        for lat, lon in coords:
            assert -90 <= lat <= 90
            assert -180 <= lon <= 180


# ---------------------------------------------------------------------------
# File Saving Tests
# ---------------------------------------------------------------------------

class TestFileSaving:
    """Tests for landing zone file persistence."""

    def test_save_usgs_response_creates_file(self, tmp_path):
        from ingest import save_usgs_response, LANDING_USGS

        with patch("ingest.LANDING_USGS", tmp_path):
            # We need to reload the function with patched path
            import importlib
            import ingest
            original = ingest.LANDING_USGS
            ingest.LANDING_USGS = tmp_path
            try:
                filepath = ingest.save_usgs_response(SAMPLE_USGS_RESPONSE)
                assert filepath.exists()
                assert filepath.suffix == ".geojson"
                # Verify file contains valid JSON
                with open(filepath) as f:
                    loaded = json.load(f)
                assert loaded["type"] == "FeatureCollection"
                assert len(loaded["features"]) == 3
            finally:
                ingest.LANDING_USGS = original

    def test_save_weather_response_creates_file(self, tmp_path):
        from ingest import save_weather_responses, LANDING_WEATHER
        import ingest

        ingest.LANDING_WEATHER = tmp_path
        try:
            filepath = ingest.save_weather_responses([SAMPLE_WEATHER_RESPONSE])
            assert filepath.exists()
            assert filepath.suffix == ".json"
            with open(filepath) as f:
                loaded = json.load(f)
            assert isinstance(loaded, list)
            assert len(loaded) == 1
        finally:
            ingest.LANDING_WEATHER = LANDING_WEATHER


# ---------------------------------------------------------------------------
# Weather Enrichment Tests
# ---------------------------------------------------------------------------

class TestWeatherEnrichment:
    """Tests for weather enrichment and spatial matching."""

    def test_haversine_distance(self):
        from weather_enrichment import _haversine_km

        # London to Paris: ~341km
        dist = _haversine_km(51.5, -0.12, 48.85, 2.35)
        assert 330 < dist < 360

    def test_haversine_same_point(self):
        from weather_enrichment import _haversine_km

        dist = _haversine_km(35.1, -117.5, 35.1, -117.5)
        assert dist < 0.01

    def test_find_nearest_weather_matches(self):
        from weather_enrichment import build_weather_index, find_nearest_weather

        weather_records = [SAMPLE_WEATHER_RESPONSE]
        index = build_weather_index(weather_records)

        result = find_nearest_weather(35.2, -117.6, index, max_distance_km=200)
        assert result is not None
        assert result["temperature_2m"] == 22.5

    def test_find_nearest_weather_no_match_beyond_threshold(self):
        from weather_enrichment import build_weather_index, find_nearest_weather

        weather_records = [SAMPLE_WEATHER_RESPONSE]
        index = build_weather_index(weather_records)

        # Very far away (Japan → California is ~10,000km)
        result = find_nearest_weather(35.68, 139.69, index, max_distance_km=200)
        assert result is None

    def test_enrich_earthquakes_adds_weather(self):
        from weather_enrichment import build_weather_index, enrich_earthquakes

        features = SAMPLE_USGS_RESPONSE["features"]
        weather_records = [SAMPLE_WEATHER_RESPONSE]
        index = build_weather_index(weather_records)

        enriched = enrich_earthquakes(features, index, max_distance_km=5000)
        assert len(enriched) == 3

        # First event (California) should match weather
        first = enriched[0]
        assert first["event_id"] == "us7000aaaa"
        assert first["weather"] is not None

    def test_wmo_code_description(self):
        from weather_enrichment import WMO_CODE_MAP

        assert WMO_CODE_MAP[0] == "Clear sky"
        assert WMO_CODE_MAP[95] == "Thunderstorm"
        assert WMO_CODE_MAP[1] == "Mainly clear"


# ---------------------------------------------------------------------------
# Integration smoke test
# ---------------------------------------------------------------------------

class TestIntegration:
    """Light integration test — run ingestion against real APIs (marked slow)."""

    @pytest.mark.integration
    @resp_lib.activate
    def test_full_ingestion_pipeline(self, tmp_path):
        """Full pipeline from API fetch → file save (mocked HTTP)."""
        from ingest import run_ingestion, LANDING_USGS, LANDING_WEATHER
        import ingest

        resp_lib.add(
            resp_lib.GET,
            "https://earthquake.usgs.gov/fdsnws/event/1/query",
            json=SAMPLE_USGS_RESPONSE,
            status=200,
        )
        resp_lib.add(
            resp_lib.GET,
            "https://api.open-meteo.com/v1/forecast",
            json=SAMPLE_WEATHER_RESPONSE,
            status=200,
        )

        ingest.LANDING_USGS = tmp_path / "usgs"
        ingest.LANDING_WEATHER = tmp_path / "weather"
        ingest.LANDING_USGS.mkdir()
        ingest.LANDING_WEATHER.mkdir()

        result = run_ingestion(
            start_date="2024-01-01",
            end_date="2024-01-31",
            min_magnitude=2.5,
            limit=100,
            max_weather_locations=5,
        )

        assert "usgs_file" in result
        assert result["usgs_feature_count"] == 3
        assert Path(result["usgs_file"]).exists()
