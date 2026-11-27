# SeismoSense — Deduplication Strategy

## Overview

USGS regularly re-issues earthquake events as more seismograph stations report in,  
resulting in updated magnitude estimates, location refinements, and status changes.  
SeismoSense must handle these updates without creating duplicate rows.

## Deduplication Key

**Primary key:** `earthquake_event.event_id` — the USGS-assigned alphanumeric event ID  
(e.g., `us7000kmpb`, `ci39646143`). This ID is globally unique and stable across USGS updates.

**Version indicator:** `updated_epoch_ms` — UNIX timestamp (milliseconds) from  
`properties.updated` in the USGS GeoJSON. USGS increments this whenever any property changes.

## Update Rule (3NF Layer)

```
IF event_id already exists in earthquake_event:
    IF new.updated_epoch_ms > existing.updated_epoch_ms:
        UPDATE row with new values
        UPDATE raw_payload with new JSON blob
    ELSE:
        SKIP (we already have the same or newer version)
ELSE:
    INSERT new row
```

This is implemented in `src/normalize.py::upsert_earthquake()`.

## Deduplication in Silver Layer (PySpark)

The Bronze table uses `mode("append")` — it accumulates all ingestion runs.  
The Silver layer deduplicates using a window function:

```python
from pyspark.sql import Window
from pyspark.sql import functions as F

window_spec = Window.partitionBy("event_id").orderBy(F.col("updated_epoch_ms").desc())

df_deduped = (df_valid
    .withColumn("_rank", F.row_number().over(window_spec))
    .filter(F.col("_rank") == 1)   # keep only the most-recently-updated version
    .drop("_rank")
)
```

Silver uses `mode("overwrite")` — the full deduplicated snapshot is rewritten on each run.

## Edge Cases Handled

| Scenario | Handling |
|---|---|
| Same event_id, same `updated_epoch_ms` | SKIP — identical record, no-op |
| Same event_id, newer `updated_epoch_ms` | UPDATE — overwrite with latest data |
| Same event_id, older `updated_epoch_ms` | SKIP — we have a newer version already |
| Null `event_id` | Record filtered out in Silver validation step |
| Null `updated_epoch_ms` | Treated as 0 → record is updated by any future version |
| Deleted USGS events (status = "deleted") | Retained in DB; `status` column reflects deletion |

## Raw Payload Preservation

Every `earthquake_event` row retains the original GeoJSON feature as a JSON string in  
`raw_payload`. This provides full traceability — even after updates, the latest raw  
USGS response is always accessible. For forensics, the Bronze Delta table retains  
*all* historical versions with `pipeline_run_id` lineage.

## Landing Zone Idempotency

The ingestion script (`src/ingest.py`) always writes new timestamped files:
```
landing_zone/usgs/earthquakes_20240315T120000Z.geojson
landing_zone/usgs/earthquakes_20240316T120000Z.geojson
```

Re-running ingestion creates a new file — it never overwrites existing files.  
The normalization step processes the latest file and applies the upsert logic above.

## Example

| Run | event_id | magnitude | updated_epoch_ms | Action |
|---|---|---|---|---|
| Run 1 | us7000kmpb | 6.1 | 1700000000000 | INSERT |
| Run 2 | us7000kmpb | 6.2 | 1700003600000 | UPDATE (mag revised) |
| Run 3 | us7000kmpb | 6.2 | 1700003600000 | SKIP (identical) |
| Run 4 | us7000kmpb | 6.3 | 1700007200000 | UPDATE (mag revised again) |

Final DB state: one row for `us7000kmpb` with magnitude 6.3 and full latest payload.
