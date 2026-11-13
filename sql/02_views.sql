-- Views over the raw tables. Safe to re-run (CREATE OR REPLACE).
-- Same placeholders as 01_tables.sql.

-- Dedup view: the idempotency strategy.
-- hourly_raw is append-only (the sandbox has no MERGE or DELETE), and hourly
-- runs fetch overlapping windows, so the same (city, hour) can appear many
-- times. This view keeps exactly one row per (city_id, ts):
--   1. archive (ERA5 reanalysis) beats forecast-model data
--   2. otherwise the most recently ingested row wins
CREATE OR REPLACE VIEW `{project}.{dataset}.{prefix}v_hourly` AS
SELECT * EXCEPT (rn)
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY city_id, ts
      ORDER BY IF(source = 'archive', 0, 1), ingested_at DESC
    ) AS rn
  FROM `{project}.{dataset}.{prefix}hourly_raw`
)
WHERE rn = 1;
