-- Tables for the weather pipeline. Safe to re-run (IF NOT EXISTS everywhere).
--
-- Placeholders filled in by common/bq.py:
--   {project}, {dataset}  from .env or the workflow's variables
--   {prefix}              empty for the real tables, "_smoke_" for the smoke test
--
-- hourly_raw is deliberately NOT partitioned. In the BigQuery sandbox,
-- partitions expire 60 days after their partition date, so a partition for
-- 2000-01-01 would be deleted the moment it was written. Clustering on
-- (city_id, ts) still keeps per-city and time-range queries cheap.

CREATE TABLE IF NOT EXISTS `{project}.{dataset}.{prefix}cities` (
  city_id   STRING NOT NULL,
  name      STRING,
  latitude  FLOAT64,
  longitude FLOAT64,
  timezone  STRING
);

CREATE TABLE IF NOT EXISTS `{project}.{dataset}.{prefix}hourly_raw` (
  city_id              STRING    NOT NULL,
  ts                   TIMESTAMP NOT NULL,
  temperature_2m       FLOAT64,
  relative_humidity_2m FLOAT64,
  dew_point_2m         FLOAT64,
  apparent_temperature FLOAT64,
  precipitation        FLOAT64,
  pressure_msl         FLOAT64,
  cloud_cover          FLOAT64,
  wind_speed_10m       FLOAT64,
  wind_direction_10m   FLOAT64,
  weather_code         INT64,
  source               STRING    NOT NULL,
  ingested_at          TIMESTAMP NOT NULL,
  run_id               STRING    NOT NULL
)
CLUSTER BY city_id, ts;

CREATE TABLE IF NOT EXISTS `{project}.{dataset}.{prefix}ingest_log` (
  run_id        STRING    NOT NULL,
  started_at    TIMESTAMP NOT NULL,
  finished_at   TIMESTAMP,
  status        STRING    NOT NULL,
  window_start  TIMESTAMP,
  window_end    TIMESTAMP,
  cities_ok     INT64,
  cities_failed INT64,
  rows_loaded   INT64,
  error_message STRING
);

-- Added in Phase 4: how the run started (scheduled, manual, or local).
-- An ALTER instead of a new column in the CREATE above, so the existing table gets it too.
ALTER TABLE `{project}.{dataset}.{prefix}ingest_log` ADD COLUMN IF NOT EXISTS triggered_by STRING;
