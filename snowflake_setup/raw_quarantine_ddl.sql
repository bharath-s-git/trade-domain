-- RAW.TRADES_QUARANTINE: the schema-drift safety net. A payload
-- that fails stream_task_consume.sql's contract guard is routed here
-- instead of silently becoming NULL in STAGING. Idempotent.
--
-- MUST run before stream_task_consume.sql, which references this table.
-- Run as ACCOUNTADMIN (or another role with CREATE TABLE on RAW) against a
-- database/schema already provisioned.

USE DATABASE TRADE_PLATFORM;

CREATE TABLE IF NOT EXISTS RAW.TRADES_QUARANTINE (
  raw_payload        VARIANT       NOT NULL,
  batch_id           STRING        NOT NULL,
  load_ts            TIMESTAMP_LTZ NOT NULL,
  source_record_id   STRING        NOT NULL,
  quarantine_reason  STRING        NOT NULL,
  quarantined_at     TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Contract-violating RAW payloads, routed here instead of silently NULLed in STAGING. Alerted on via the native alerts.';

-- TRANSFORMER is SELECT-only on RAW by design (LOADER writes RAW).
-- This table is the one deliberate exception: the Stream/Task consumer,
-- owned by TRANSFORMER (see stream_task_consume.sql), must be able to
-- write quarantined rows here. Table-specific, not schema-wide, so
-- TRANSFORMER still cannot INSERT into RAW.TRADES_RAW itself.
GRANT SELECT, INSERT ON TABLE RAW.TRADES_QUARANTINE TO ROLE TRANSFORMER;
