-- RAW landing objects for the ingestion layer. Idempotent (CREATE ... IF
-- NOT EXISTS) — safe to run via `load_to_snowflake.py --bootstrap` or by
-- hand. Assumes TRADE_PLATFORM and its schemas already exist (the
-- Terraform apply or snowflake_setup/bootstrap.sql).
--
-- Terraform provisions account-level objects (database/schema/
-- warehouse/role) only; table/stage/file-format DDL for RAW, and later
-- CORE/MART, is owned by SQL/dbt (this file, and the dbt models) rather
-- than Terraform — keeping schema evolution in the same tool that runs the
-- transformations against it.

USE DATABASE TRADE_PLATFORM;

CREATE FILE FORMAT IF NOT EXISTS RAW.JSON_FORMAT
  TYPE = JSON
  STRIP_OUTER_ARRAY = FALSE
  COMPRESSION = AUTO;

CREATE STAGE IF NOT EXISTS RAW.INTERNAL_STAGE
  FILE_FORMAT = RAW.JSON_FORMAT
  COMMENT = 'Internal stage for load_to_snowflake.py PUT/COPY INTO landing.';

CREATE TABLE IF NOT EXISTS RAW.TRADES_RAW (
  raw_payload      VARIANT       NOT NULL,
  batch_id         STRING        NOT NULL,
  file_name        STRING        NOT NULL,
  file_row_number  NUMBER        NOT NULL,
  load_ts          TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
  source_record_id STRING        NOT NULL, -- trade_id||'|'||version, for traceability without flattening
  record_hash      STRING        NOT NULL  -- MD5(raw_payload::STRING); dedup/audit aid, see CONTROL.DUPLICATE_FILE_LOG
)
COMMENT = 'Immutable, append-only landing for trade records. No transformation, no dedup rejection at this layer.';

CREATE TABLE IF NOT EXISTS CONTROL.DUPLICATE_FILE_LOG (
  record_hash         STRING        NOT NULL,
  original_batch_id   STRING        NOT NULL,
  duplicate_batch_id  STRING        NOT NULL,
  detected_at         TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Audit trail for record_hash values re-observed under a different batch_id than their first load (file-level dedup). Non-fatal to loading; feeds the monitoring views.';
