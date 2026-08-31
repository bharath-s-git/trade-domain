-- CONTROL.RECONCILIATION_LOG: formal ownership of the table
-- reconcile_batch_counts.py self-creates idempotently (`create table if
-- not exists`, same shape as below) as a stand-in ahead of this file.
-- Run as ACCOUNTADMIN (or TRANSFORMER, which already holds CREATE TABLE on
-- CONTROL) against a database/schema already provisioned.
--
-- One row per (batch_id, reconciliation attempt) -- not upserted, so a
-- batch retried after a fix produces a second row rather than overwriting
-- the evidence of the earlier mismatch.
--
-- target_trade_date is nullable, batch_id is nullable: a backfill run
-- (reprocess_date.py) reconciles by trade_date, not a single batch_id
-- -- it can span every batch that ever landed a row for that date. A row
-- is either batch-scoped (batch_id set, target_trade_date null, the live
-- pipeline's path) or date-scoped (target_trade_date set, batch_id null,
-- the backfill path), distinguishable in the same table rather than a
-- separate one.

USE DATABASE TRADE_PLATFORM;

CREATE TABLE IF NOT EXISTS CONTROL.RECONCILIATION_LOG (
  batch_id          STRING,
  target_trade_date DATE,
  input_count       NUMBER        NOT NULL,
  accepted_count    NUMBER        NOT NULL,
  rejected_count    NUMBER        NOT NULL,
  mismatch          BOOLEAN       NOT NULL,
  reconciled_at     TIMESTAMP_LTZ NOT NULL DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'One row per batch or backfill reconciliation attempt. mismatch=TRUE drives the reconciliation-mismatch alert.';

-- Migration-safe for an account where this table already existed under an
-- earlier shape (batch_id NOT NULL, no target_trade_date) -- CREATE ... IF
-- NOT EXISTS above is a no-op against an existing table, so these ALTERs
-- are what actually apply the current shape.
ALTER TABLE CONTROL.RECONCILIATION_LOG ADD COLUMN IF NOT EXISTS target_trade_date DATE;
ALTER TABLE CONTROL.RECONCILIATION_LOG ALTER COLUMN batch_id DROP NOT NULL;

-- TRANSFORMER already has SELECT/INSERT/UPDATE/DELETE on all CONTROL
-- tables (present + future) via the account foundation's schema-level
-- grant -- no table-specific grant needed here, unlike
-- RAW.TRADES_QUARANTINE's deliberate exception.
