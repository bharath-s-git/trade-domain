-- Snowflake-native RAW -> STAGING consumption. A Stream tracks new
-- RAW.TRADES_RAW rows; a Task flattens contract-valid ones into
-- STAGING.TRADES_STAGED and routes the rest to RAW.TRADES_QUARANTINE via a
-- single INSERT ALL that reads the stream exactly once — no external code
-- touches RAW after load. Idempotent. (v7: an earlier two-statement design
-- read the stream twice and silently dropped contract-violating rows; see
-- the comment on the task body below.)
--
-- Run raw_quarantine_ddl.sql FIRST (this task's body references
-- RAW.TRADES_QUARANTINE). Run this file as ACCOUNTADMIN (or another role
-- with CREATE STREAM/CREATE TASK on RAW and CREATE TABLE on STAGING).
--
-- Ownership is transferred to TRANSFORMER at the end: per the account
-- foundation's own design ("ACCOUNTADMIN used solely for the one-time Terraform bootstrap, never
-- for day-to-day runs"), this Task is an ongoing operational pipeline
-- stage, not a bootstrap action, so it must not keep running as
-- ACCOUNTADMIN. TRANSFORMER already holds exactly the privileges this task
-- needs (SELECT on RAW, INSERT on STAGING and RAW.TRADES_QUARANTINE).

USE DATABASE TRADE_PLATFORM;

CREATE TABLE IF NOT EXISTS STAGING.TRADES_STAGED (
  trade_id          STRING        NOT NULL,
  version           NUMBER        NOT NULL,
  trade_date        DATE          NOT NULL,
  maturity_date     DATE          NOT NULL,
  counterparty      STRING,
  instrument_type   STRING,
  notional          NUMBER(38, 2),
  currency          STRING,
  price             NUMBER(38, 6),
  source_system     STRING,
  trade_timestamp   TIMESTAMP_LTZ,
  batch_id          STRING        NOT NULL,
  load_ts           TIMESTAMP_LTZ NOT NULL,
  source_record_id  STRING        NOT NULL
)
COMMENT = 'Flattened, typed trade records consumed from RAW.TRADES_RAW_STREAM by RAW.CONSUME_TRADES_TASK. Business-rule validity (notional>0, valid currency, non-null counterparty) is NOT enforced here — only contract shape is; business rules are enforced in the dbt tests.';

CREATE STREAM IF NOT EXISTS RAW.TRADES_RAW_STREAM ON TABLE RAW.TRADES_RAW;

-- CREATE OR REPLACE, not IF NOT EXISTS: a task's body can't be updated by
-- re-running an IF NOT EXISTS statement (it just no-ops once the task
-- exists), and this task's definition is expected to be redeployed as the
-- guard logic evolves. Safe to replace freely — a task carries no data of
-- its own, only a definition/schedule.
--
-- If this task is currently owned by TRANSFORMER (i.e. this file has been
-- run successfully once before), CREATE OR REPLACE must be run AS
-- TRANSFORMER, not ACCOUNTADMIN: replacing an object requires ownership,
-- and ACCOUNTADMIN has no automatic privilege over an object owned by
-- another role (the same reason EXECUTE TASK required USE ROLE TRANSFORMER
-- earlier). On a first-ever run this file's ACCOUNTADMIN connection is
-- fine, since the task doesn't exist yet.
--
-- Left SUSPENDED (Snowflake's default for a newly created/replaced task)
-- rather than RESUMEd: defaulting to Airflow-triggered for the local/demo
-- environment avoids surprise credit consumption on a trial account.
-- The Airflow DAG calls
-- `EXECUTE TASK RAW.CONSUME_TRADES_TASK` on demand; a suspended task can
-- still be triggered ad hoc this way regardless of its SCHEDULE. To make
-- it fully native/always-on instead, run
-- `ALTER TASK RAW.CONSUME_TRADES_TASK RESUME;`.
CREATE OR REPLACE TASK RAW.CONSUME_TRADES_TASK
  WAREHOUSE = WH_INGEST
  SCHEDULE = '1 MINUTE'
WHEN SYSTEM$STREAM_HAS_DATA('RAW.TRADES_RAW_STREAM')
AS
-- (v7) A single INSERT ALL reads the stream exactly once and routes each
-- row to exactly one destination. Two separate statements each reading
-- FROM RAW.TRADES_RAW_STREAM do NOT work: a stream's offset advances based
-- on what a statement READS, not what it inserts — so the first statement
-- to read it (even one whose WHERE matches nothing) consumes the row for
-- the whole task, leaving the second statement nothing to see. Reproduced
-- live: a contract-violating row vanished from the stream without landing
-- in either STAGING or RAW.TRADES_QUARANTINE.
INSERT ALL
  WHEN is_contract_valid THEN
    INTO STAGING.TRADES_STAGED (trade_id, version, trade_date, maturity_date, counterparty,
                                 instrument_type, notional, currency, price, source_system,
                                 trade_timestamp, batch_id, load_ts, source_record_id)
    VALUES (trade_id, version, trade_date, maturity_date, counterparty,
            instrument_type, notional, currency, price, source_system,
            trade_timestamp, batch_id, load_ts, source_record_id)
  ELSE
    -- (v3) Anything the guard excludes is not silently dropped — it is
    -- quarantined for investigation.
    INTO RAW.TRADES_QUARANTINE (raw_payload, batch_id, load_ts, source_record_id, quarantine_reason)
    VALUES (raw_payload, batch_id, load_ts, source_record_id, quarantine_reason)
SELECT
  raw_payload,
  raw_payload:trade_id::STRING AS trade_id,
  raw_payload:version::NUMBER AS version,
  raw_payload:trade_date::DATE AS trade_date,
  raw_payload:maturity_date::DATE AS maturity_date,
  raw_payload:counterparty::STRING AS counterparty,
  raw_payload:instrument_type::STRING AS instrument_type,
  raw_payload:notional::NUMBER(38, 2) AS notional,
  raw_payload:currency::STRING AS currency,
  raw_payload:price::NUMBER(38, 6) AS price,
  raw_payload:source_system::STRING AS source_system,
  raw_payload:trade_timestamp::TIMESTAMP_LTZ AS trade_timestamp,
  batch_id, load_ts, source_record_id,
  -- (v3) contract guard: only rows with every required field present and
  -- correctly typed are flattened into STAGING at all. (v7) Cast to a
  -- scalar type before the NULL check — a JSON `null` in the VARIANT is
  -- NOT SQL NULL until cast, so an uncast IS NOT NULL check silently lets
  -- a missing field through.
  (raw_payload:trade_id::STRING IS NOT NULL
   AND raw_payload:version::NUMBER IS NOT NULL
   AND TRY_CAST(raw_payload:trade_date::STRING AS DATE) IS NOT NULL
   AND TRY_CAST(raw_payload:maturity_date::STRING AS DATE) IS NOT NULL) AS is_contract_valid,
  CASE
    WHEN raw_payload:trade_id::STRING IS NULL THEN 'MISSING_TRADE_ID'
    WHEN raw_payload:version::NUMBER IS NULL THEN 'MISSING_VERSION'
    WHEN TRY_CAST(raw_payload:trade_date::STRING AS DATE) IS NULL THEN 'INVALID_TRADE_DATE'
    WHEN TRY_CAST(raw_payload:maturity_date::STRING AS DATE) IS NULL THEN 'INVALID_MATURITY_DATE'
    ELSE 'UNKNOWN_CONTRACT_VIOLATION'
  END AS quarantine_reason
FROM RAW.TRADES_RAW_STREAM
WHERE METADATA$ACTION = 'INSERT';

-- Required for TRANSFORMER to ever execute this task (scheduled or via
-- EXECUTE TASK) once ownership is transferred below — a role needs the
-- account-level EXECUTE TASK privilege regardless of object ownership.
-- ACCOUNTADMIN has this implicitly; a custom role does not by default.
GRANT EXECUTE TASK ON ACCOUNT TO ROLE TRANSFORMER;

-- STAGING.TRADES_STAGED needs no explicit grant here: the account
-- foundation's Terraform already grants TRANSFORMER SELECT/INSERT/UPDATE/DELETE on ALL and FUTURE
-- tables in STAGING, which covers this table automatically now that it
-- exists — an explicit GRANT OWNERSHIP would in fact fail here (Snowflake
-- refuses to transfer ownership to a role that already holds a dependent
-- grant on the object, e.g. that existing DELETE, without an explicit
-- REVOKE CURRENT GRANTS, which isn't needed when a plain grant already
-- covers what TRANSFORMER needs).
--
-- A STREAM is a different object type, so the "future tables" grant
-- doesn't cover it — TRANSFORMER needs an explicit read grant. SELECT is
-- sufficient (it only needs to consume the stream, not own/drop it).
GRANT SELECT ON STREAM RAW.TRADES_RAW_STREAM TO ROLE TRANSFORMER;

-- The TASK itself does need ownership transferred: task execution runs
-- with the OWNER role's privileges (not the caller's, and there is no
-- "caller" at all for a SCHEDULE-driven run), so leaving it owned by
-- ACCOUNTADMIN would mean this ongoing pipeline stage runs with
-- unrestricted privileges every time it fires — exactly what the
-- "ACCOUNTADMIN never for day-to-day runs" principle rules out.
GRANT OWNERSHIP ON TASK RAW.CONSUME_TRADES_TASK TO ROLE TRANSFORMER COPY CURRENT GRANTS;
