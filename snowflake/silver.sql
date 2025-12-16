CREATE SCHEMA IF NOT EXISTS SILVER;

CREATE OR REPLACE TABLE SILVER.events_parsed AS
SELECT
  raw:"driver_id"::STRING    AS driver_id,
  raw:"event_type"::STRING   AS event_type,
  raw:"latitude"::FLOAT      AS latitude,
  raw:"longitude"::FLOAT     AS longitude,
  raw:"speed"::FLOAT         AS speed,
  TRY_TO_TIMESTAMP_NTZ(raw:"timestamp"::STRING) AS event_ts,
  loaded_at
FROM RAW.events_raw;
