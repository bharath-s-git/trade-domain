-- Native Snowflake ALERTs. Snowflake-native alerting covers data-plane
-- anomalies invisible to Airflow -- e.g. a Task silently skipped
-- because its warehouse was suspended -- and the two staleness/
-- reconciliation alerts below are deliberately redundant with the
-- Airflow-side freshness_monitor_dag / reconcile_batch_counts.py: if
-- Airflow itself is down, only the Snowflake-native side still fires (see
-- docs/adr/0005-fail-closed-build-ordering-and-freshness-watchdog.md).
--
-- Run as TRANSFORMER (owns CREATE ALERT + EXECUTE ALERT on CONTROL),
-- after snowflake_setup/bootstrap.sql (or Terraform) has created the
-- TRADE_PLATFORM_ALERTS email notification integration and granted
-- TRANSFORMER USAGE on it -- CALL SYSTEM$SEND_EMAIL below fails without
-- that integration existing first.
--
-- ALERT ... created SUSPENDED by default in Snowflake -- every alert below
-- ends with an explicit ALTER ALERT ... RESUME, or it will never fire.
-- {{ALERT_EMAIL}} is substituted from the ALERT_EMAIL env var by
-- scripts/run_sql.py (the same var the Airflow DAGs' on_failure_callback
-- already uses) -- must match var.alert_notification_emails /
-- bootstrap.sql's ALLOWED_RECIPIENTS, and be a *verified* email on some
-- Snowflake user in the account, or SYSTEM$SEND_EMAIL fails at fire time.
-- Run via: scripts/run_sql.py --file snowflake_setup/native_alerts.sql
-- --role TRANSFORMER --warehouse WH_TRANSFORM (never paste this directly
-- into Snowsight -- the placeholder won't be substituted).
--
-- Assumption: WH_TRANSFORM runs every alert below. Alert conditions here
-- are single, cheap scalar/EXISTS queries, so a dedicated alert warehouse
-- would be over-provisioning for this scale -- not WH_CI, which ADR 0004's
-- isolation design reserves for clone/CI/backfill workloads specifically.
--
-- {{FRESHNESS_SLA_MINUTES:120}} and {{REJECTION_RATE_THRESHOLD:0.05}} read
-- from the environment (with the shown defaults) the same way
-- {{ALERT_EMAIL}} does. FRESHNESS_SLA_MINUTES is the same variable name
-- freshness_monitor_dag.py already reads, so the Airflow-side and
-- Snowflake-native staleness checks can be set from one shared value at
-- deploy time instead of two independently-hardcoded numbers.

USE DATABASE TRADE_PLATFORM;

-- ============================================================
-- 1. Task-failure alert: any Task run in the last hour ended FAILED.
-- ============================================================
CREATE OR REPLACE ALERT CONTROL.ALERT_TASK_FAILURE
  WAREHOUSE = WH_TRANSFORM
  SCHEDULE = '60 MINUTE'
  IF (EXISTS (
    SELECT 1
    FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
        SCHEDULED_TIME_RANGE_START => DATEADD('hour', -1, CURRENT_TIMESTAMP())
    ))
    WHERE state = 'FAILED'
  ))
  THEN
    CALL SYSTEM$SEND_EMAIL(
      'TRADE_PLATFORM_ALERTS',
      '{{ALERT_EMAIL}}',
      'Trade Platform: Task failure in the last hour',
      'CONTROL.V_TASK_FAILURES has details. Check SHOW ALERTS HISTORY for this alert''s run history.'
    );

ALTER ALERT CONTROL.ALERT_TASK_FAILURE RESUME;

-- ============================================================
-- 2. Data-quality alert: latest batch's rejection rate exceeds threshold.
--    A data-plane check, not an infra one -- rejected_trades can be
--    non-empty and the pipeline still "succeeded" by Airflow's definition.
-- ============================================================
CREATE OR REPLACE ALERT CONTROL.ALERT_HIGH_REJECTION_RATE
  WAREHOUSE = WH_TRANSFORM
  SCHEDULE = '60 MINUTE'
  IF (EXISTS (
    WITH latest_batch AS (
      SELECT batch_id, MAX(load_ts) AS load_ts
      FROM RAW.TRADES_RAW
      GROUP BY batch_id
      ORDER BY load_ts DESC
      LIMIT 1
    ),
    counts AS (
      SELECT
        lb.batch_id,
        (SELECT COUNT(*) FROM RAW.TRADES_RAW WHERE batch_id = lb.batch_id) AS input_count,
        (SELECT COUNT(*) FROM AUDIT.REJECTED_TRADES WHERE batch_id = lb.batch_id) AS rejected_count
      FROM latest_batch lb
    )
    SELECT 1
    FROM counts
    WHERE input_count > 0
      AND (rejected_count / input_count) > {{REJECTION_RATE_THRESHOLD:0.05}}
  ))
  THEN
    CALL SYSTEM$SEND_EMAIL(
      'TRADE_PLATFORM_ALERTS',
      '{{ALERT_EMAIL}}',
      'Trade Platform: high rejection rate on latest batch',
      'The most recent batch''s rejection rate exceeded {{REJECTION_RATE_THRESHOLD:0.05}}. Check AUDIT.REJECTED_TRADES.'
    );

ALTER ALERT CONTROL.ALERT_HIGH_REJECTION_RATE RESUME;

-- ============================================================
-- 3. (v2) Data-staleness alert: independent of Airflow, own schedule.
--    Same freshness check as the Airflow-side freshness_monitor_dag --
--    deliberately redundant, see docs/adr/0005.
-- ============================================================
CREATE OR REPLACE ALERT CONTROL.ALERT_DATA_STALENESS
  WAREHOUSE = WH_TRANSFORM
  SCHEDULE = '15 MINUTE'
  -- HAVING with no GROUP BY treats RAW.TRADES_RAW as one implicit group --
  -- if the table is completely empty (never loaded a single batch),
  -- MAX(load_ts) is NULL and the comparison is NULL/unknown, so this alert
  -- stays silent in that specific edge case. The Airflow-side
  -- freshness_monitor_dag covers it instead (explicit "RAW.TRADES_RAW is
  -- empty" raise) -- an accepted gap, not a fix needed here, since an
  -- account with zero batches ever loaded also has no Airflow-independent
  -- audience to alert.
  IF (EXISTS (
    SELECT 1
    FROM RAW.TRADES_RAW
    HAVING DATEDIFF('minute', MAX(load_ts), CURRENT_TIMESTAMP()) > {{FRESHNESS_SLA_MINUTES:120}}
  ))
  THEN
    CALL SYSTEM$SEND_EMAIL(
      'TRADE_PLATFORM_ALERTS',
      '{{ALERT_EMAIL}}',
      'Trade Platform: data staleness SLA breached (Snowflake-native)',
      'RAW.TRADES_RAW has had no new batch within the SLA window. This alert runs independently of Airflow -- if you are also seeing freshness_monitor_dag fire, both watchdogs agree; if only this one fired, check whether Airflow itself is down.'
    );

ALTER ALERT CONTROL.ALERT_DATA_STALENESS RESUME;

-- ============================================================
-- 4. (v2) Reconciliation-mismatch alert: fires on any new mismatch=TRUE
--    row in CONTROL.RECONCILIATION_LOG (written by reconcile_batch_counts.py).
-- ============================================================
CREATE OR REPLACE ALERT CONTROL.ALERT_RECONCILIATION_MISMATCH
  WAREHOUSE = WH_TRANSFORM
  SCHEDULE = '30 MINUTE'
  IF (EXISTS (
    SELECT 1
    FROM CONTROL.RECONCILIATION_LOG
    WHERE mismatch = TRUE
      AND reconciled_at >= DATEADD('minute', -30, CURRENT_TIMESTAMP())
  ))
  THEN
    CALL SYSTEM$SEND_EMAIL(
      'TRADE_PLATFORM_ALERTS',
      '{{ALERT_EMAIL}}',
      'Trade Platform: reconciliation mismatch detected',
      'CONTROL.RECONCILIATION_LOG has a new mismatch=TRUE row -- input_count did not equal accepted_count + rejected_count for a recent batch.'
    );

ALTER ALERT CONTROL.ALERT_RECONCILIATION_MISMATCH RESUME;

-- ============================================================
-- Verification (run manually after triggering a deliberate failure):
--   SHOW ALERTS;
--   SELECT * FROM TABLE(INFORMATION_SCHEMA.ALERT_HISTORY(
--     ALERT_NAME => 'CONTROL.ALERT_TASK_FAILURE'
--   )) ORDER BY scheduled_time DESC;
-- ============================================================
