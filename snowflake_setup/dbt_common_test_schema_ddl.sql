-- Schema for platform/dbt_common's own genericity-proof test model +
-- fixture. Not one of the six trade-domain schemas
-- (RAW/STAGING/CORE/MART/AUDIT/CONTROL) — dbt_common is meant to be
-- domain-agnostic, so its own test artifacts get a dedicated schema
-- rather than polluting a trade-domain one.
USE DATABASE TRADE_PLATFORM;

CREATE SCHEMA IF NOT EXISTS DBT_COMMON_TEST
  DATA_RETENTION_TIME_IN_DAYS = 1
  COMMENT = 'Throwaway artifacts for platform/dbt_common package tests. Not a trade-domain schema.';

GRANT USAGE ON SCHEMA DBT_COMMON_TEST TO ROLE TRANSFORMER;
GRANT CREATE TABLE, CREATE VIEW ON SCHEMA DBT_COMMON_TEST TO ROLE TRANSFORMER;
GRANT SELECT, INSERT, UPDATE, DELETE ON FUTURE TABLES IN SCHEMA DBT_COMMON_TEST TO ROLE TRANSFORMER;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA DBT_COMMON_TEST TO ROLE TRANSFORMER;

-- CI_SERVICE mirrors TRANSFORMER's table grants here so
-- platform/dbt_common/tests/assert_raises_without_tiebreak.sh can run from
-- CI on WH_CI, never WH_TRANSFORM (ADR 0004's hard constraint). Not a
-- "production data" exception the way CI_SERVICE's
-- otherwise-empty granted_schema_privileges avoids -- DBT_COMMON_TEST is
-- itself a throwaway package-test schema, not trade-domain data.
--
-- No SELECT-on-views grant for CI_SERVICE (unlike TRANSFORMER above): the
-- negative-test script only asserts the dbt run's exit code, never queries
-- the resulting view's data -- and keeping this to table privileges only
-- keeps this SQL fallback in parity with what
-- platform/terraform_modules/snowflake_role's generic table_privileges
-- mechanism can actually express (it has no view-grant equivalent).
GRANT USAGE ON SCHEMA DBT_COMMON_TEST TO ROLE CI_SERVICE;
GRANT CREATE TABLE, CREATE VIEW ON SCHEMA DBT_COMMON_TEST TO ROLE CI_SERVICE;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA DBT_COMMON_TEST TO ROLE CI_SERVICE;
GRANT SELECT, INSERT, UPDATE, DELETE ON FUTURE TABLES IN SCHEMA DBT_COMMON_TEST TO ROLE CI_SERVICE;
