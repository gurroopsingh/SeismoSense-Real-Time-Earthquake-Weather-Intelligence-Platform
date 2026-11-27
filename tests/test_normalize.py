"""
tests/test_normalize.py — Unit tests for 3NF normalization module
"""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))


SAMPLE_USGS_DATA = {
    "type": "FeatureCollection",
    "features": [
        {
            "type": "Feature",
            "id": "us7000aaaa",
            "properties": {
                "mag": 5.1, "place": "Test City", "time": 1700000000000,
                "updated": 1700003600000, "magType": "mw", "type": "earthquake",
                "status": "reviewed", "tsunami": 0, "sig": 400, "net": "us",
                "alert": None, "url": "https://usgs.gov/eventpage/us7000aaaa",
                "detail": "", "felt": None, "cdi": None, "mmi": None,
                "nst": None, "dmin": None, "rms": None, "gap": None, "title": "M 5.1",
            },
            "geometry": {"type": "Point", "coordinates": [-117.5, 35.1, 10.2]},
        },
        {
            "type": "Feature",
            "id": "us7000bbbb",
            "properties": {
                "mag": 3.2, "place": "Somewhere", "time": 1699900000000,
                "updated": 1699903600000, "magType": "ml", "type": "earthquake",
                "status": "automatic", "tsunami": 0, "sig": 150, "net": "ci",
                "alert": None, "url": "", "detail": "", "felt": None, "cdi": None,
                "mmi": None, "nst": None, "dmin": None, "rms": None, "gap": None, "title": "M 3.2",
            },
            "geometry": {"type": "Point", "coordinates": [-117.9, 35.4, 8.5]},
        },
    ],
}

SAMPLE_WEATHER_DATA = [
    {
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
        "_query_latitude": 35.1,
        "_query_longitude": -117.5,
        "_fetched_at": "2024-01-15T12:00:00+00:00",
    }
]


class TestNormalization:
    """Tests for the normalization pipeline."""

    def test_normalize_creates_tables(self, tmp_path):
        """normalize_landing_zone creates all 3NF tables."""
        import os
        os.environ["DATABASE_URL"] = f"sqlite:///{tmp_path / 'test.db'}"

        # Import after setting env
        import importlib
        import normalize
        importlib.reload(normalize)

        usgs_file = tmp_path / "earthquakes.geojson"
        weather_file = tmp_path / "weather.json"

        with open(usgs_file, "w") as f:
            json.dump(SAMPLE_USGS_DATA, f)
        with open(weather_file, "w") as f:
            json.dump(SAMPLE_WEATHER_DATA, f)

        result = normalize.normalize_landing_zone(usgs_file, weather_file)

        assert result["inserted"] == 2
        assert result["errors"] == 0

    def test_deduplication_skips_same_version(self, tmp_path):
        """Reinserting same events (same updated_epoch_ms) → skipped."""
        import os
        os.environ["DATABASE_URL"] = f"sqlite:///{tmp_path / 'dedup.db'}"

        import importlib
        import normalize
        importlib.reload(normalize)

        usgs_file = tmp_path / "earthquakes.geojson"
        with open(usgs_file, "w") as f:
            json.dump(SAMPLE_USGS_DATA, f)

        # First run
        result1 = normalize.normalize_landing_zone(usgs_file)
        assert result1["inserted"] == 2

        # Second run — same data, should skip
        result2 = normalize.normalize_landing_zone(usgs_file)
        assert result2["skipped"] == 2
        assert result2["inserted"] == 0

    def test_deduplication_updates_newer_version(self, tmp_path):
        """Reinserting with newer updated_epoch_ms → updated."""
        import os
        os.environ["DATABASE_URL"] = f"sqlite:///{tmp_path / 'update.db'}"

        import importlib
        import normalize
        importlib.reload(normalize)

        usgs_file = tmp_path / "earthquakes.geojson"
        with open(usgs_file, "w") as f:
            json.dump(SAMPLE_USGS_DATA, f)

        result1 = normalize.normalize_landing_zone(usgs_file)
        assert result1["inserted"] == 2

        # Create updated version with same event_id but newer timestamp
        updated_data = {
            "type": "FeatureCollection",
            "features": [
                {
                    **SAMPLE_USGS_DATA["features"][0],
                    "properties": {
                        **SAMPLE_USGS_DATA["features"][0]["properties"],
                        "mag": 5.3,  # revised magnitude
                        "updated": 1700010000000,  # newer timestamp
                    },
                }
            ],
        }
        usgs_file2 = tmp_path / "earthquakes_updated.geojson"
        with open(usgs_file2, "w") as f:
            json.dump(updated_data, f)

        result2 = normalize.normalize_landing_zone(usgs_file2)
        assert result2["updated"] == 1

    def test_handles_missing_coordinates(self, tmp_path):
        """Events without coordinates are skipped gracefully."""
        import os
        os.environ["DATABASE_URL"] = f"sqlite:///{tmp_path / 'nullcoords.db'}"

        import importlib
        import normalize
        importlib.reload(normalize)

        bad_data = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature", "id": "bad001",
                    "properties": {
                        "mag": 4.0, "place": "Nowhere", "time": 1700000000000,
                        "updated": 1700003600000, "magType": "mw", "type": "earthquake",
                        "status": "reviewed", "tsunami": 0, "sig": 200, "net": "us",
                        "alert": None, "url": "", "detail": "", "felt": None, "cdi": None,
                        "mmi": None, "nst": None, "dmin": None, "rms": None, "gap": None,
                        "title": "M 4.0", "code": "0001", "tz": None,
                    },
                    "geometry": None,  # missing geometry
                }
            ],
        }
        usgs_file = tmp_path / "bad_coords.geojson"
        with open(usgs_file, "w") as f:
            json.dump(bad_data, f)

        result = normalize.normalize_landing_zone(usgs_file)
        assert result["skipped"] == 1
        assert result["errors"] == 0
