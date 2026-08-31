-- Curates a small, stable, versioned reference dataset for the zero-copy
-- clone tooling (scripts/clone_environment.sh). Run ONCE, manually, as
-- ACCOUNTADMIN — after loading and processing exactly one fixed,
-- deterministic generator batch through the full ingestion/processing/
-- transform pipeline (generate_trades.py --seed <N> --count <M>, load,
-- EXECUTE TASK, dbt build). This snapshot is then frozen: re-run only when
-- a deliberately new reference dataset is needed, not on every pipeline
-- run — that's what keeps it "small and stable" rather than growing with
-- every batch RAW.TRADES_RAW accumulates.
--
-- Replace <BATCH_ID> below with that fixed batch's actual batch_id before
-- running.

USE DATABASE TRADE_PLATFORM;
-- batch_20260830T073155421335: a 500-row batch already run through the
-- full ingestion/processing/transform pipeline (loaded, Stream/Task-
-- consumed, dbt-built) — reused here rather than generating a fresh one.
SET batch_id = 'batch_20260830T073155421335';

CREATE SCHEMA IF NOT EXISTS REFERENCE_SNAPSHOT
  DATA_RETENTION_TIME_IN_DAYS = 1
  COMMENT = 'Small, stable, versioned reference dataset — the clone source for scripts/clone_environment.sh. Frozen; not updated on every pipeline run.';

-- One table per pipeline stage, prefixed by origin schema since all four
-- must coexist in this single schema (CREATE SCHEMA ... CLONE clones an
-- entire schema, not individual tables across schemas).
CREATE OR REPLACE TABLE REFERENCE_SNAPSHOT.RAW_TRADES_RAW AS
SELECT * FROM RAW.TRADES_RAW WHERE batch_id = $batch_id;

CREATE OR REPLACE TABLE REFERENCE_SNAPSHOT.STAGING_TRADES_STAGED AS
SELECT * FROM STAGING.TRADES_STAGED WHERE batch_id = $batch_id;

CREATE OR REPLACE TABLE REFERENCE_SNAPSHOT.CORE_TRADES_CURRENT AS
SELECT * FROM CORE.TRADES_CURRENT WHERE batch_id = $batch_id;

CREATE OR REPLACE TABLE REFERENCE_SNAPSHOT.AUDIT_REJECTED_TRADES AS
SELECT * FROM AUDIT.REJECTED_TRADES WHERE batch_id = $batch_id;

-- CI_SERVICE has zero standing grants on live schemas by design —
-- this file is what gives it exactly what it needs: read access
-- to clone FROM, and CREATE SCHEMA to clone INTO. Whatever schema it
-- creates via CLONE, it owns automatically (standard Snowflake behavior),
-- so no further grants are needed for it to read/write/drop its own clones.
GRANT CREATE SCHEMA ON DATABASE TRADE_PLATFORM TO ROLE CI_SERVICE;
GRANT USAGE ON SCHEMA REFERENCE_SNAPSHOT TO ROLE CI_SERVICE;
GRANT SELECT ON ALL TABLES IN SCHEMA REFERENCE_SNAPSHOT TO ROLE CI_SERVICE;
GRANT SELECT ON FUTURE TABLES IN SCHEMA REFERENCE_SNAPSHOT TO ROLE CI_SERVICE;
