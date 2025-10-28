# Feature Dictionary

## Base fields
- `entity_id`  
  The sensor / source / device ID this record refers to.

- `timestamp_snapshot`  
  ISO 8601 timestamp (UTC) of the most recent event considered in this feature snapshot.

- `latest_value`  
  The most recent observed numeric value for this entity from `curated.events`.

## Statistical context features
- `rolling_mean_5`  
  Mean of the last 5 valid `value` readings for this entity, ordered by timestamp.  
  Why it matters: smooths noise and represents short-term normal behavior.

- `rolling_std_5`  
  Standard deviation of the last 5 values.  
  Why it matters: tells us how "stable" or "noisy" the recent behavior is.

- `rolling_zscore_latest`  
  Formula:  
  `(latest_value - rolling_mean_5) / rolling_std_5`  
  Why it matters: how extreme the most recent value is compared to recent behavior. High = spike.

## Behavior / status features
- `event_rate_per_min`  
  Approximate rate of events for this entity in events/minute, based on the last ~5 timestamps.  
  Why it matters: low rate can mean the device is going offline.

- `gap_minutes_since_prev`  
  Number of minutes between the last two events for this entity.  
  Why it matters: too big a gap means data stopped flowing.

- `is_spiking`  
  True if `rolling_zscore_latest > 2`.  
  Why it matters: “this sensor suddenly jumped abnormally high.”

- `is_silent`  
  True if `gap_minutes_since_prev > 2`.  
  Why it matters: “this sensor basically went quiet / offline.”

## Upstream fields we inherit from curated.events
(These come from the join in `transform_pipeline.py`)

- `value_delta`  
  `value - baseline_mean`.  
  Positive means we're above expected baseline.

- `z_score`  
  `(value - baseline_mean) / baseline_std`.  
  Statistical anomaly score using long-term baseline instead of short rolling window.

- `is_outlier`  
  True if `abs(z_score) > 3`.  
  Classic "3 sigma rule": usually means severe anomaly.
