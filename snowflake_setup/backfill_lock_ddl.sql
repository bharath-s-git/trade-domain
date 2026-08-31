-- CONTROL.BACKFILL_LOCK: concurrency guard for backfill_dag.py.
-- One row per target_trade_date currently being reprocessed -- acquired
-- at DAG start (INSERT ... WHERE NOT EXISTS), released at DAG end or on
-- failure (DELETE), via reprocess_date.py. Also prevents a same-day
-- backfill/rerun from overlapping trade_pipeline_dag's own live run for
-- the same date: both paths acquire the same lock row (see
-- docs/adr/0008-backfill-and-late-arrival-isolation.md).
--
-- Run as ACCOUNTADMIN (or TRANSFORMER, which already holds CREATE TABLE on
-- CONTROL) against a database/schema already provisioned.

USE DATABASE TRADE_PLATFORM;

CREATE TABLE IF NOT EXISTS CONTROL.BACKFILL_LOCK (
  target_trade_date  DATE          NOT NULL,
  locked_at           TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP(),
  locked_by_run_id    STRING        NOT NULL,
  CONSTRAINT pk_backfill_lock PRIMARY KEY (target_trade_date)
)
COMMENT = 'Concurrency guard: one row per target_trade_date currently being reprocessed. Absence of a row = free to acquire.';

-- TRANSFORMER already has SELECT/INSERT/UPDATE/DELETE on all CONTROL
-- tables (present + future) via the account foundation's schema-level
-- grant -- no table-specific grant needed here.
