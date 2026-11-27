"""
normalize.py — Loads raw landing-zone JSON into the 3NF relational schema.

Tables (see sql/create_tables.sql):
  - location          — unique geographic locations (1-degree-grid deduplicated)
  - earthquake_event  — one row per USGS earthquake event
  - weather_observation — one row per weather enrichment data point

Deduplication strategy:
  - Primary key = USGS event_id (e.g. "us7000kmpb")
  - On conflict: update if `updated_epoch_ms` is newer (USGS can re-issue events)
  - Preserves raw JSON in `raw_payload` column for full traceability
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from dotenv import load_dotenv

from weather_enrichment import build_weather_index, enrich_earthquakes

load_dotenv()

log = logging.getLogger("seismosense.normalize")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

BASE_DIR = Path(__file__).resolve().parent.parent

# Default to SQLite for portability; override DATABASE_URL env var for Postgres
DATABASE_URL = os.getenv("DATABASE_URL", f"sqlite:///{BASE_DIR / 'seismosense.db'}")

# ---------------------------------------------------------------------------
# SQLAlchemy Engine & Schema
# ---------------------------------------------------------------------------

def get_engine() -> sa.Engine:
    return sa.create_engine(DATABASE_URL, echo=False)


metadata = sa.MetaData()

location_table = sa.Table(
    "location",
    metadata,
    sa.Column("location_id", sa.Integer, primary_key=True, autoincrement=True),
    sa.Column("latitude", sa.Float, nullable=False),
    sa.Column("longitude", sa.Float, nullable=False),
    sa.Column("depth_km", sa.Float),
    sa.Column("place_description", sa.Text),
    sa.Column("grid_cell_lat", sa.Integer),
    sa.Column("grid_cell_lon", sa.Integer),
    sa.UniqueConstraint("grid_cell_lat", "grid_cell_lon", name="uq_location_grid"),
)

earthquake_event_table = sa.Table(
    "earthquake_event",
    metadata,
    sa.Column("event_id", sa.String(50), primary_key=True),
    sa.Column("location_id", sa.Integer, sa.ForeignKey("location.location_id")),
    sa.Column("magnitude", sa.Float),
    sa.Column("magnitude_type", sa.String(20)),
    sa.Column("time_utc", sa.DateTime(timezone=True)),
    sa.Column("updated_utc", sa.DateTime(timezone=True)),
    sa.Column("updated_epoch_ms", sa.BigInteger),
    sa.Column("place", sa.Text),
    sa.Column("alert", sa.String(20)),
    sa.Column("status", sa.String(20)),
    sa.Column("tsunami", sa.Integer),
    sa.Column("sig", sa.Integer),
    sa.Column("net", sa.String(10)),
    sa.Column("felt", sa.Integer),
    sa.Column("cdi", sa.Float),
    sa.Column("mmi", sa.Float),
    sa.Column("event_type", sa.String(30)),
    sa.Column("depth_km", sa.Float),
    sa.Column("url", sa.Text),
    sa.Column("raw_payload", sa.JSON),
    sa.Column("ingested_at", sa.DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)),
)

weather_observation_table = sa.Table(
    "weather_observation",
    metadata,
    sa.Column("obs_id", sa.Integer, primary_key=True, autoincrement=True),
    sa.Column("event_id", sa.String(50), sa.ForeignKey("earthquake_event.event_id")),
    sa.Column("latitude", sa.Float),
    sa.Column("longitude", sa.Float),
    sa.Column("temperature_2m", sa.Float),
    sa.Column("relative_humidity_2m", sa.Float),
    sa.Column("wind_speed_10m", sa.Float),
    sa.Column("wind_direction_10m", sa.Float),
    sa.Column("precipitation", sa.Float),
    sa.Column("weather_code", sa.Integer),
    sa.Column("weather_description", sa.Text),
    sa.Column("surface_pressure", sa.Float),
    sa.Column("match_distance_km", sa.Float),
    sa.Column("fetched_at", sa.DateTime(timezone=True)),
    sa.Column("ingested_at", sa.DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)),
)


def create_tables(engine: sa.Engine) -> None:
    metadata.create_all(engine)
    log.info("Tables created/verified in %s", DATABASE_URL)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _epoch_ms_to_dt(ms: int | None) -> datetime | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def _get_or_create_location(
    conn: sa.Connection,
    lat: float,
    lon: float,
    depth: float | None,
    place: str | None,
) -> int:
    """Return existing location_id or insert and return new one."""
    grid_lat = round(lat) if lat is not None else None
    grid_lon = round(lon) if lon is not None else None

    row = conn.execute(
        sa.select(location_table.c.location_id).where(
            sa.and_(
                location_table.c.grid_cell_lat == grid_lat,
                location_table.c.grid_cell_lon == grid_lon,
            )
        )
    ).fetchone()

    if row:
        return row[0]

    result = conn.execute(
        location_table.insert().values(
            latitude=lat,
            longitude=lon,
            depth_km=depth,
            place_description=place,
            grid_cell_lat=grid_lat,
            grid_cell_lon=grid_lon,
        )
    )
    pk = result.inserted_primary_key
    if pk:
        return pk[0]
    # Fallback re-query (Postgres RETURNING)
    row2 = conn.execute(
        sa.select(location_table.c.location_id).where(
            sa.and_(
                location_table.c.grid_cell_lat == grid_lat,
                location_table.c.grid_cell_lon == grid_lon,
            )
        )
    ).fetchone()
    return row2[0] if row2 else -1


def upsert_earthquake(
    conn: sa.Connection,
    record: dict[str, Any],
    location_id: int,
) -> str:
    """Insert or update (if newer) an earthquake event. Returns 'inserted'/'updated'/'skipped'."""
    event_id = record["event_id"]
    existing = conn.execute(
        sa.select(
            earthquake_event_table.c.event_id,
            earthquake_event_table.c.updated_epoch_ms,
        ).where(earthquake_event_table.c.event_id == event_id)
    ).fetchone()

    new_updated = record.get("updated_epoch_ms")
    if existing:
        if new_updated and existing[1] and new_updated <= existing[1]:
            return "skipped"
        conn.execute(
            earthquake_event_table.update()
            .where(earthquake_event_table.c.event_id == event_id)
            .values(
                location_id=location_id,
                magnitude=record.get("magnitude"),
                magnitude_type=record.get("magnitude_type"),
                time_utc=_epoch_ms_to_dt(record.get("time_epoch_ms")),
                updated_utc=_epoch_ms_to_dt(new_updated),
                updated_epoch_ms=new_updated,
                place=record.get("place"),
                alert=record.get("alert"),
                status=record.get("status"),
                tsunami=record.get("tsunami"),
                sig=record.get("sig"),
                net=record.get("net"),
                felt=record.get("felt"),
                cdi=record.get("cdi"),
                mmi=record.get("mmi"),
                event_type=record.get("event_type"),
                depth_km=record.get("depth_km"),
                url=record.get("url"),
                raw_payload=record,
                ingested_at=datetime.now(timezone.utc),
            )
        )
        return "updated"

    conn.execute(
        earthquake_event_table.insert().values(
            event_id=event_id,
            location_id=location_id,
            magnitude=record.get("magnitude"),
            magnitude_type=record.get("magnitude_type"),
            time_utc=_epoch_ms_to_dt(record.get("time_epoch_ms")),
            updated_utc=_epoch_ms_to_dt(new_updated),
            updated_epoch_ms=new_updated,
            place=record.get("place"),
            alert=record.get("alert"),
            status=record.get("status"),
            tsunami=record.get("tsunami"),
            sig=record.get("sig"),
            net=record.get("net"),
            felt=record.get("felt"),
            cdi=record.get("cdi"),
            mmi=record.get("mmi"),
            event_type=record.get("event_type"),
            depth_km=record.get("depth_km"),
            url=record.get("url"),
            raw_payload=record,
            ingested_at=datetime.now(timezone.utc),
        )
    )
    return "inserted"


def insert_weather_observation(
    conn: sa.Connection,
    event_id: str,
    weather: dict[str, Any],
) -> None:
    """Insert a weather observation for an earthquake event."""
    fetched_at = None
    if weather.get("fetched_at"):
        try:
            fetched_at = datetime.fromisoformat(weather["fetched_at"])
        except ValueError:
            pass

    conn.execute(
        weather_observation_table.insert().values(
            event_id=event_id,
            latitude=weather.get("lat"),
            longitude=weather.get("lon"),
            temperature_2m=weather.get("temperature_2m"),
            relative_humidity_2m=weather.get("relative_humidity_2m"),
            wind_speed_10m=weather.get("wind_speed_10m"),
            wind_direction_10m=weather.get("wind_direction_10m"),
            precipitation=weather.get("precipitation"),
            weather_code=weather.get("weather_code"),
            weather_description=weather.get("weather_description"),
            surface_pressure=weather.get("surface_pressure"),
            match_distance_km=weather.get("_match_distance_km"),
            fetched_at=fetched_at,
            ingested_at=datetime.now(timezone.utc),
        )
    )


# ---------------------------------------------------------------------------
# Main normalization pipeline
# ---------------------------------------------------------------------------

def normalize_landing_zone(
    usgs_path: str | Path,
    weather_path: str | Path | None = None,
) -> dict[str, Any]:
    """
    Load a USGS GeoJSON file and optional weather JSON file, enrich events,
    and load normalized records into the 3NF relational schema.

    Returns a summary dict with insert/update/skip counts.
    """
    engine = get_engine()
    create_tables(engine)

    # Load raw data
    with open(usgs_path, "r", encoding="utf-8") as fh:
        usgs_data = json.load(fh)
    features = usgs_data.get("features", [])
    log.info("Loaded %d features from %s", len(features), usgs_path)

    weather_records: list[dict[str, Any]] = []
    if weather_path and Path(weather_path).exists():
        with open(weather_path, "r", encoding="utf-8") as fh:
            weather_records = json.load(fh)
        log.info("Loaded %d weather records from %s", len(weather_records), weather_path)

    weather_index = build_weather_index(weather_records)
    enriched = enrich_earthquakes(features, weather_index)

    counts = {"inserted": 0, "updated": 0, "skipped": 0, "errors": 0}

    # Process each record in its own transaction so one failure doesn't abort all
    for record in enriched:
        try:
            if record.get("latitude") is None:
                log.warning("Skipping event %s - missing coordinates", record.get("event_id"))
                counts["skipped"] += 1
                continue

            with engine.begin() as conn:
                loc_id = _get_or_create_location(
                    conn,
                    lat=record["latitude"],
                    lon=record["longitude"],
                    depth=record.get("depth_km"),
                    place=record.get("place"),
                )
                action = upsert_earthquake(conn, record, loc_id)
                counts[action] += 1

                if record.get("weather") and action != "skipped":
                    insert_weather_observation(conn, record["event_id"], record["weather"])
                # engine.begin() auto-commits on clean exit

        except Exception as exc:  # noqa: BLE001
            log.error("Error processing event %s: %s", record.get("event_id"), exc)
            counts["errors"] += 1

    log.info("Normalization complete - %s", counts)
    return counts


if __name__ == "__main__":
    import argparse
    import glob

    parser = argparse.ArgumentParser(description="Normalize landing zone into 3NF DB")
    parser.add_argument("--usgs-file", help="Specific USGS GeoJSON file to load")
    parser.add_argument("--weather-file", help="Specific weather JSON file to load")
    args = parser.parse_args()

    if not args.usgs_file:
        usgs_files = sorted(
            glob.glob(str(BASE_DIR / "landing_zone" / "usgs" / "*.geojson"))
        )
        if not usgs_files:
            print("No USGS files found in landing_zone/usgs/")
            raise SystemExit(1)
        args.usgs_file = usgs_files[-1]
        log.info("Auto-selected latest USGS file: %s", args.usgs_file)

    if not args.weather_file:
        weather_files = sorted(
            glob.glob(str(BASE_DIR / "landing_zone" / "weather" / "*.json"))
        )
        if weather_files:
            args.weather_file = weather_files[-1]
            log.info("Auto-selected latest weather file: %s", args.weather_file)

    result = normalize_landing_zone(args.usgs_file, args.weather_file)
    print(json.dumps(result, indent=2))
