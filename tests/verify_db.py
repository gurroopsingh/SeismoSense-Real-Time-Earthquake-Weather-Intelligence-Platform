import sqlite3, os
db = r'e:\PROJECTS\SeismoSense\seismosense.db'
conn = sqlite3.connect(db)
cur = conn.cursor()
print('=== 3NF DATABASE VERIFICATION ===')
for tbl in ['location','earthquake_event','weather_observation']:
    cur.execute(f'SELECT COUNT(*) FROM {tbl}')
    print(f'  {tbl}: {cur.fetchone()[0]} rows')

print()
print('=== MAGNITUDE DISTRIBUTION ===')
cur.execute("""
SELECT
  CASE WHEN magnitude < 4.0 THEN 'Light'
       WHEN magnitude < 5.0 THEN 'Moderate'
       WHEN magnitude < 6.0 THEN 'Strong'
       ELSE 'Major+'
  END as cat,
  COUNT(*) as cnt,
  ROUND(MIN(magnitude),1) as min_mag,
  ROUND(MAX(magnitude),1) as max_mag
FROM earthquake_event
GROUP BY cat ORDER BY MIN(magnitude)
""")
for row in cur.fetchall():
    print(f'  {row}')

print()
print('=== TOP 5 EARTHQUAKES ===')
cur.execute('SELECT event_id, magnitude, place, depth_km FROM earthquake_event ORDER BY magnitude DESC LIMIT 5')
for row in cur.fetchall():
    print(f'  {row}')

print()
print('=== UNIQUE LOCATIONS ===')
cur.execute('SELECT COUNT(*) FROM location')
print(f'  Unique 1-degree grid cells: {cur.fetchone()[0]}')

print()
print('=== WEATHER SAMPLE (3 rows) ===')
cur.execute('SELECT event_id, temperature_2m, weather_description, wind_speed_10m FROM weather_observation LIMIT 3')
for row in cur.fetchall():
    print(f'  {row}')

print()
print('=== DEDUPLICATION TEST (run normalize twice) ===')
print('  (see test_normalize.py for automated test)')

conn.close()
print(f'\nDB size: {os.path.getsize(db):,} bytes')
