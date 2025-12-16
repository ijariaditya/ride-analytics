CREATE SCHEMA IF NOT EXISTS GOLD;

CREATE OR REPLACE TABLE GOLD.driver_metrics AS
SELECT
  driver_id,
  DATE_TRUNC('hour', event_ts) AS window_start,
  COUNT(*) AS events_count,
  AVG(speed) AS avg_speed
FROM SILVER.events_parsed
GROUP BY driver_id, DATE_TRUNC('hour', event_ts);
