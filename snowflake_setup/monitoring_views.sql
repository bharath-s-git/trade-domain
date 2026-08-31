-- Monitoring views. Run as TRANSFORMER (owns CREATE VIEW on CONTROL) after
-- SNOWFLAKE.USAGE_VIEWER's database-role grant is in place (see
-- bootstrap.sql / main.tf) -- required before these views compile, not
-- just before they return rows.
--
-- Two different latency profiles, deliberately mixed per source:
--   - SNOWFLAKE.ACCOUNT_USAGE.* (QUERY_HISTORY, WAREHOUSE_METERING_HISTORY):
--     up to ~45min-3hr latency -- fine for cost/trend views, wrong tool for
--     "did the last run just fail."
--   - INFORMATION_SCHEMA.<table_function>() (TASK_HISTORY, COPY_HISTORY):
--     near-real-time, ~7-14 day retention -- used wherever a fresh signal
--     actually matters (task failures, load errors).
--
-- Idempotent (CREATE OR REPLACE VIEW).

USE DATABASE TRADE_PLATFORM;

-- ============================================================
-- 1. Query failures (ACCOUNT_USAGE -- trend/audit view, not a live signal)
-- ============================================================
CREATE OR REPLACE VIEW CONTROL.V_QUERY_FAILURES AS
SELECT
    query_id,
    query_text,
    user_name,
    role_name,
    warehouse_name,
    error_code,
    error_message,
    start_time,
    total_elapsed_time / 1000 AS elapsed_seconds
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE database_name = 'TRADE_PLATFORM'
  AND execution_status = 'FAIL'
  AND start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
ORDER BY start_time DESC;

-- ============================================================
-- 2. Task failures (INFORMATION_SCHEMA -- near-real-time)
-- ============================================================
CREATE OR REPLACE VIEW CONTROL.V_TASK_FAILURES AS
SELECT
    name AS task_name,
    state,
    scheduled_time,
    query_start_time,
    completed_time,
    error_code,
    error_message
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    SCHEDULED_TIME_RANGE_START => DATEADD('day', -7, CURRENT_TIMESTAMP())
))
WHERE state = 'FAILED'
ORDER BY scheduled_time DESC;

-- ============================================================
-- 3. COPY INTO load errors (INFORMATION_SCHEMA -- near-real-time)
-- ============================================================
CREATE OR REPLACE VIEW CONTROL.V_COPY_LOAD_ERRORS AS
SELECT
    file_name,
    status,
    row_count,
    row_parsed,
    error_count,
    first_error_message,
    last_load_time
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
    TABLE_NAME => 'RAW.TRADES_RAW',
    START_TIME => DATEADD('day', -7, CURRENT_TIMESTAMP())
))
WHERE status != 'Loaded' OR error_count > 0
ORDER BY last_load_time DESC;

-- ============================================================
-- 4. Duplicate-file signal (CONTROL.DUPLICATE_FILE_LOG) --
--    "content re-arrived under a different file name," see
--    docs/adr/0001-ingestion-pattern.md.
-- ============================================================
CREATE OR REPLACE VIEW CONTROL.V_DUPLICATE_FILE_SIGNALS AS
SELECT
    record_hash,
    original_batch_id,
    duplicate_batch_id,
    detected_at
FROM CONTROL.DUPLICATE_FILE_LOG
ORDER BY detected_at DESC;

-- ============================================================
-- 5. Warehouse credit burn (ACCOUNT_USAGE -- cost/trend view)
-- ============================================================
CREATE OR REPLACE VIEW CONTROL.V_WAREHOUSE_CREDIT_USAGE AS
SELECT
    warehouse_name,
    DATE_TRUNC('day', start_time) AS usage_date,
    SUM(credits_used) AS credits_used
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE warehouse_name IN ('WH_INGEST', 'WH_TRANSFORM', 'WH_CI')
  AND start_time >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY warehouse_name, DATE_TRUNC('day', start_time)
ORDER BY usage_date DESC, warehouse_name;

-- ============================================================
-- 6. Single freshness/success dashboard query -- joins
--    CONTROL.PIPELINE_RUN_LOG (pipeline_run_metadata macro), the latest
--    RAW batch's freshness, and the latest CONTROL.RECONCILIATION_LOG
--    row. One row per model in the most recent dbt invocation;
--    freshness/reconciliation columns repeat across those rows by design
--    (a single query the case study's dashboard/reviewer can run once,
--    not three queries to cross-reference by hand).
-- ============================================================
CREATE OR REPLACE VIEW CONTROL.V_PIPELINE_FRESHNESS_AND_SUCCESS AS
WITH latest_batch AS (
    SELECT
        MAX(load_ts) AS last_load_ts,
        DATEDIFF('minute', MAX(load_ts), CURRENT_TIMESTAMP()) AS minutes_since_last_batch
    FROM RAW.TRADES_RAW
),
latest_run AS (
    SELECT
        pipeline_run_id,
        model_name,
        status,
        rows_affected,
        execution_time,
        logged_at,
        ROW_NUMBER() OVER (PARTITION BY model_name ORDER BY logged_at DESC) AS rn
    FROM CONTROL.PIPELINE_RUN_LOG
),
latest_reconciliation AS (
    SELECT
        batch_id,
        input_count,
        accepted_count,
        rejected_count,
        mismatch,
        reconciled_at,
        ROW_NUMBER() OVER (ORDER BY reconciled_at DESC) AS rn
    FROM CONTROL.RECONCILIATION_LOG
)
SELECT
    lb.last_load_ts,
    lb.minutes_since_last_batch,
    lr.model_name,
    lr.status AS last_model_status,
    lr.rows_affected,
    lr.execution_time,
    lr.logged_at AS model_last_run_at,
    rec.batch_id AS last_reconciled_batch_id,
    rec.mismatch AS last_reconciliation_mismatch,
    rec.reconciled_at AS last_reconciliation_at
FROM latest_batch lb
CROSS JOIN (SELECT * FROM latest_run WHERE rn = 1) lr
LEFT JOIN (SELECT * FROM latest_reconciliation WHERE rn = 1) rec ON TRUE;
