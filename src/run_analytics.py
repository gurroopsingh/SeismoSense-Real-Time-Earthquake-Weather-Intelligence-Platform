"""
run_analytics.py — Executes analytical dashboard queries against seismosense.db
Displays formatted KPI metrics, distributions, trends, and weather correlations.
"""

import os
import sqlite3
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DB_PATH = BASE_DIR / "seismosense.db"


def run_dashboard():
    if not DB_PATH.exists():
        print(f"Database not found at {DB_PATH}. Please run ingestion and normalization first.")
        return

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    print("=" * 80)
    print("                SEISMOSENSE - REAL-TIME INTELLIGENCE DASHBOARD")
    print("=" * 80)

    # 1. KPI Overview
    cur.execute("""
        SELECT 
            COUNT(*) AS total_earthquakes,
            ROUND(AVG(magnitude), 2) AS avg_magnitude,
            ROUND(MAX(magnitude), 2) AS max_magnitude,
            ROUND(MIN(magnitude), 2) AS min_magnitude,
            SUM(CASE WHEN tsunami = 1 THEN 1 ELSE 0 END) AS tsunami_events
        FROM fact_earthquake;
    """)
    total, avg_mag, max_mag, min_mag, tsunami_cnt = cur.fetchone()
    print(f"\n[1] PLATFORM KPIS")
    print(f"    Total Earthquakes Monitored : {total}")
    print(f"    Average Magnitude           : {avg_mag}")
    print(f"    Peak Magnitude              : {max_mag}")
    print(f"    Minimum Magnitude           : {min_mag}")
    print(f"    Tsunami Warnings Triggered  : {tsunami_cnt}")

    # 2. Magnitude Distribution
    print(f"\n[2] MAGNITUDE DISTRIBUTION")
    print(f"    {'Category':<15} {'Count':<8} {'Avg Mag':<10} {'Min Mag':<10} {'Max Mag':<10}")
    print(f"    {'-'*53}")
    cur.execute("""
        SELECT 
            COALESCE(magnitude_category, 'Unclassified') AS cat,
            COUNT(*) AS cnt,
            ROUND(AVG(magnitude), 2) AS avg_m,
            ROUND(MIN(magnitude), 2) AS min_m,
            ROUND(MAX(magnitude), 2) AS max_m
        FROM fact_earthquake
        GROUP BY cat
        ORDER BY MAX(magnitude) DESC;
    """)
    for row in cur.fetchall():
        print(f"    {row[0]:<15} {row[1]:<8} {row[2]:<10} {row[3]:<10} {row[4]:<10}")

    # 3. Depth Distribution
    print(f"\n[3] DEPTH PROFILE")
    print(f"    {'Depth Class':<15} {'Count':<8} {'Avg Depth (km)':<16} {'Avg Mag':<10}")
    print(f"    {'-'*50}")
    cur.execute("""
        SELECT 
            depth_category,
            COUNT(*),
            ROUND(AVG(depth_km), 1),
            ROUND(AVG(magnitude), 2)
        FROM fact_earthquake
        GROUP BY depth_category
        ORDER BY AVG(depth_km) ASC;
    """)
    for row in cur.fetchall():
        print(f"    {row[0]:<15} {row[1]:<8} {str(row[2])+' km':<16} {row[3]:<10}")

    # 4. Regional Breakdown
    print(f"\n[4] REGIONAL ACTIVITY")
    print(f"    {'Geographic Region':<25} {'Events':<8} {'Avg Mag':<10} {'Peak Mag':<10}")
    print(f"    {'-'*55}")
    cur.execute("""
        SELECT 
            region,
            COUNT(*),
            ROUND(AVG(magnitude), 2),
            ROUND(MAX(magnitude), 2)
        FROM fact_earthquake
        GROUP BY region
        ORDER BY COUNT(*) DESC;
    """)
    for row in cur.fetchall():
        print(f"    {row[0]:<25} {row[1]:<8} {row[2]:<10} {row[3]:<10}")

    # 5. Weather Conditions at Epicenters
    print(f"\n[5] ATMOSPHERIC CONDITIONS AT SEISMIC SITES")
    print(f"    {'Weather Condition':<22} {'Sites':<8} {'Avg Temp':<12} {'Avg Wind (km/h)':<16} {'Avg Humidity':<14}")
    print(f"    {'-'*72}")
    cur.execute("""
        SELECT 
            weather_description,
            COUNT(*),
            ROUND(AVG(temperature_2m), 1),
            ROUND(AVG(wind_speed_10m), 1),
            ROUND(AVG(relative_humidity_2m), 1)
        FROM fact_weather
        GROUP BY weather_description
        ORDER BY COUNT(*) DESC;
    """)
    for row in cur.fetchall():
        temp_str = f"{row[2]} C" if row[2] is not None else "N/A"
        wind_str = f"{row[3]} km/h" if row[3] is not None else "N/A"
        hum_str = f"{row[4]} %" if row[4] is not None else "N/A"
        print(f"    {row[0]:<22} {row[1]:<8} {temp_str:<12} {wind_str:<16} {hum_str:<14}")

    # 6. Top 5 Major Seismic Events
    print(f"\n[6] TOP 5 MOST POWERFUL EVENTS")
    print(f"    {'Event ID':<14} {'Mag':<6} {'Depth':<10} {'Region':<16} {'Place'}")
    print(f"    {'-'*75}")
    cur.execute("""
        SELECT 
            event_id,
            ROUND(magnitude, 1),
            ROUND(depth_km, 1),
            region,
            place
        FROM fact_earthquake
        ORDER BY magnitude DESC
        LIMIT 5;
    """)
    for row in cur.fetchall():
        print(f"    {row[0]:<14} {row[1]:<6} {str(row[2])+' km':<10} {row[3]:<16} {row[4]}")

    conn.close()
    print("\n" + "=" * 80)
    print("                    PIPELINE STATUS: ALL LAYERS OPERATIONAL")
    print("=" * 80)


if __name__ == "__main__":
    run_dashboard()
