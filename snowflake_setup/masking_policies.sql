-- Enforces the confidentiality classification data_contract.yml declares on
-- notional/counterparty. Run as ACCOUNTADMIN (or another role with CREATE
-- MASKING POLICY + OWNERSHIP-equivalent ALTER rights on
-- CORE.TRADES_CURRENT), AFTER trades_current.sql has run at least once (the
-- table must already exist for ALTER TABLE ... SET MASKING POLICY to
-- succeed).
--
-- REPORTER (and the Streamlit dashboard, which queries as REPORTER) sees
-- masked values by default; TRANSFORMER (the dbt/pipeline identity) and
-- ACCOUNTADMIN see real values. There is no MART-layer copy of these raw
-- columns to also mask: trade_status_summary.sql's total_notional is an
-- aggregate SUM (already collapsed, not row-level), computed before this
-- masking applies (inside the TRANSFORMER-owned dbt run) — so the rollup
-- stays meaningful to REPORTER even though row-level notional/counterparty
-- values on CORE.TRADES_CURRENT are masked for that role.
--
-- AUDIT.REJECTED_TRADES carries the same two confidential columns (it
-- mirrors stg_trades's flattened shape) and REPORTER has read access to it
-- for the dashboard's rejection-reason breakdown -- so it needs the same
-- two policies attached, or that grant would expose unmasked values.
-- Must run AFTER trades_current.sql has run at least once
-- (rejected_trades is created as that run's side effect, same ordering
-- dependency as above).

USE DATABASE TRADE_PLATFORM;

CREATE MASKING POLICY IF NOT EXISTS CORE.mask_confidential_decimal AS (val NUMBER) RETURNS NUMBER ->
  CASE WHEN CURRENT_ROLE() IN ('TRANSFORMER', 'ACCOUNTADMIN') THEN val ELSE NULL END;

CREATE MASKING POLICY IF NOT EXISTS CORE.mask_confidential_string AS (val STRING) RETURNS STRING ->
  CASE WHEN CURRENT_ROLE() IN ('TRANSFORMER', 'ACCOUNTADMIN') THEN val ELSE '***MASKED***' END;

ALTER TABLE CORE.TRADES_CURRENT MODIFY COLUMN notional SET MASKING POLICY CORE.mask_confidential_decimal;
ALTER TABLE CORE.TRADES_CURRENT MODIFY COLUMN counterparty SET MASKING POLICY CORE.mask_confidential_string;

-- Same two policies, reused on AUDIT.REJECTED_TRADES -- masking
-- policies are account-level objects independent of the schema they were
-- created in, so no new policy definitions are needed here.
ALTER TABLE AUDIT.REJECTED_TRADES MODIFY COLUMN notional SET MASKING POLICY CORE.mask_confidential_decimal;
ALTER TABLE AUDIT.REJECTED_TRADES MODIFY COLUMN counterparty SET MASKING POLICY CORE.mask_confidential_string;
