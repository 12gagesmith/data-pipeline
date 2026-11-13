-- Dashboard layer for Looker Studio (Phase 4). Safe to re-run.
--
-- Two kinds of objects:
--   climatology, yearly_summary   TABLES built once from the seed's archive rows.
--                                 The seed never changes, so neither do they, and
--                                 the dashboard reads a few MB instead of 26 years.
--   v_*                           VIEWS, recomputed on every dashboard query, so
--                                 they always match hourly_raw.
--
-- "Day of year" uses a 365-day calendar (Feb 29 counts as Feb 28) so every
-- year lines up. The same expression appears in climatology and v_today_vs_normal.


-- The normal temperature for each city, day of year, and UTC hour: the
-- 2000-2026 average over that day plus or minus 3 days (about 190 hourly
-- readings), with the 10th and 90th percentiles as the normal range.
CREATE TABLE IF NOT EXISTS `{project}.{dataset}.{prefix}climatology` AS
WITH seed AS (
  SELECT
    city_id,
    EXTRACT(HOUR FROM ts) AS hour,
    EXTRACT(DAYOFYEAR FROM DATE(2001, EXTRACT(MONTH FROM ts),
      IF(EXTRACT(MONTH FROM ts) = 2 AND EXTRACT(DAY FROM ts) = 29, 28, EXTRACT(DAY FROM ts)))) AS src_doy,
    temperature_2m
  FROM `{project}.{dataset}.{prefix}hourly_raw`
  WHERE source = 'archive' AND temperature_2m IS NOT NULL
)
SELECT
  city_id,
  MOD(src_doy - 1 + shift + 365, 365) + 1 AS doy,
  hour,
  ROUND(AVG(temperature_2m), 2) AS mean_c,
  APPROX_QUANTILES(temperature_2m, 10)[OFFSET(1)] AS p10_c,
  APPROX_QUANTILES(temperature_2m, 10)[OFFSET(9)] AS p90_c,
  COUNT(*) AS readings
FROM seed, UNNEST(GENERATE_ARRAY(-3, 3)) AS shift
GROUP BY city_id, doy, hour;


-- One row per city per complete year of the seed (2000-2025).
CREATE TABLE IF NOT EXISTS `{project}.{dataset}.{prefix}yearly_summary` AS
SELECT
  c.city_id,
  c.name AS city,
  DATE_TRUNC(DATE(h.ts), YEAR) AS year,
  ROUND(AVG(h.temperature_2m), 2) AS mean_temp_c,
  ROUND(SUM(h.precipitation)) AS precipitation_mm,
  COUNT(*) AS hours
FROM `{project}.{dataset}.{prefix}hourly_raw` AS h
JOIN `{project}.{dataset}.{prefix}cities` AS c USING (city_id)
WHERE h.source = 'archive'
GROUP BY c.city_id, c.name, year
HAVING COUNT(*) >= 8760;


-- One row per city: how fresh and how complete its data is.
--   hours_behind   the current UTC hour minus the newest stored hour
--   missing_hours  hours absent between the oldest and newest stored hour (should be 0)
-- It reads hourly_raw directly, counting distinct hours instead of going
-- through the dedup view: same answer, half the bytes scanned.
CREATE OR REPLACE VIEW `{project}.{dataset}.{prefix}v_freshness` AS
WITH per_city AS (
  SELECT city_id, MIN(ts) AS oldest_hour, MAX(ts) AS newest_hour, COUNT(DISTINCT ts) AS hours_stored
  FROM `{project}.{dataset}.{prefix}hourly_raw`
  GROUP BY city_id
)
SELECT
  c.city_id,
  c.name AS city,
  p.newest_hour,
  DATETIME(p.newest_hour, c.timezone) AS newest_hour_local,
  TIMESTAMP_DIFF(TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), HOUR), p.newest_hour, HOUR) AS hours_behind,
  p.hours_stored,
  TIMESTAMP_DIFF(p.newest_hour, p.oldest_hour, HOUR) + 1 - p.hours_stored AS missing_hours,
  p.oldest_hour
FROM `{project}.{dataset}.{prefix}cities` AS c
LEFT JOIN per_city AS p USING (city_id);


-- One row per ingest run.
--   triggered_by   'scheduled' (GitHub's cron), 'manual' (Run workflow), or 'local'.
--                  Runs from before that column existed are filled in from the
--                  Actions tab: the first two were manual, the rest scheduled.
--   window_hours   hours fetched per city. 4 or 5 when runs are an hour apart,
--                  more when a run catches up after skipped ones.
CREATE OR REPLACE VIEW `{project}.{dataset}.{prefix}v_runs` AS
SELECT
  run_id,
  COALESCE(triggered_by,
    IF(run_id IN ('gha-43385320853-1', 'gha-43386538973-1'), 'manual', 'scheduled')) AS triggered_by,
  status,
  started_at,
  finished_at,
  TIMESTAMP_DIFF(finished_at, started_at, SECOND) AS duration_s,
  window_start,
  window_end,
  TIMESTAMP_DIFF(window_end, window_start, HOUR) + 1 AS window_hours,
  cities_ok,
  cities_failed,
  rows_loaded,
  ROUND(TIMESTAMP_DIFF(started_at, LAG(started_at) OVER (ORDER BY started_at), MINUTE) / 60, 1)
    AS hours_since_previous_run,
  error_message
FROM `{project}.{dataset}.{prefix}ingest_log`;


-- A single row of headline numbers for the scorecards.
CREATE OR REPLACE VIEW `{project}.{dataset}.{prefix}v_status` AS
SELECT f.*, r.*
FROM (
  SELECT
    MAX(hours_behind) AS hours_behind,
    SUM(missing_hours) AS missing_hours,
    SUM(hours_stored) AS hours_stored,
    MIN(newest_hour) AS newest_hour
  FROM `{project}.{dataset}.{prefix}v_freshness`
) AS f
CROSS JOIN (
  SELECT
    COUNTIF(started_at > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)) AS runs_last_24h,
    COUNTIF(started_at > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
            AND triggered_by = 'scheduled') AS scheduled_runs_last_24h,
    ROUND(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(started_at), MINUTE) / 60, 1) AS hours_since_last_run,
    ARRAY_AGG(status ORDER BY started_at DESC LIMIT 1)[OFFSET(0)] AS last_run_status
  FROM `{project}.{dataset}.{prefix}v_runs`
) AS r;


-- The last 14 days, hour by hour, next to the normal for that city, day, and hour.
CREATE OR REPLACE VIEW `{project}.{dataset}.{prefix}v_today_vs_normal` AS
SELECT
  h.city_id,
  c.name AS city,
  h.ts,
  DATETIME(h.ts, c.timezone) AS local_time,
  h.temperature_2m AS temp_c,
  n.mean_c AS normal_c,
  n.p10_c,
  n.p90_c,
  ROUND(h.temperature_2m - n.mean_c, 1) AS anomaly_c,
  h.source
FROM `{project}.{dataset}.{prefix}v_hourly` AS h
JOIN `{project}.{dataset}.{prefix}cities` AS c ON c.city_id = h.city_id
JOIN `{project}.{dataset}.{prefix}climatology` AS n
  ON n.city_id = h.city_id
  AND n.hour = EXTRACT(HOUR FROM h.ts)
  AND n.doy = EXTRACT(DAYOFYEAR FROM DATE(2001, EXTRACT(MONTH FROM h.ts),
        IF(EXTRACT(MONTH FROM h.ts) = 2 AND EXTRACT(DAY FROM h.ts) = 29, 28, EXTRACT(DAY FROM h.ts))))
WHERE h.ts >= TIMESTAMP_SUB(TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), HOUR), INTERVAL 14 DAY);


-- One row per city: its last 24 stored hours compared with normal.
CREATE OR REPLACE VIEW `{project}.{dataset}.{prefix}v_anomaly_24h` AS
SELECT
  city_id,
  city,
  MAX(local_time) AS through_local_time,
  ROUND(AVG(temp_c), 1) AS temp_c,
  ROUND(AVG(normal_c), 1) AS normal_c,
  ROUND(AVG(temp_c) - AVG(normal_c), 1) AS anomaly_c,
  COUNTIF(temp_c > p90_c) AS hours_above_normal_range,
  COUNTIF(temp_c < p10_c) AS hours_below_normal_range
FROM (
  SELECT *, MAX(ts) OVER (PARTITION BY city_id) AS newest
  FROM `{project}.{dataset}.{prefix}v_today_vs_normal`
)
WHERE ts > TIMESTAMP_SUB(newest, INTERVAL 24 HOUR)
GROUP BY city_id, city;
