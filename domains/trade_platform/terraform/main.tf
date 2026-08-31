# Trade domain composition of the reusable platform/terraform_modules.
#
# Auth: SNOWFLAKE_ORGANIZATION_NAME / SNOWFLAKE_ACCOUNT_NAME / SNOWFLAKE_USER
# / SNOWFLAKE_PASSWORD (or SNOWFLAKE_PRIVATE_KEY) env vars — never committed.
# See scripts/setup_snowflake_trial.md.
#
# ACCOUNTADMIN is used only for this one-time bootstrap apply; day-to-day
# pipeline runs use LOADER/TRANSFORMER/REPORTER/CI_SERVICE.

terraform {
  required_providers {
    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 1.0"
    }
  }
}

provider "snowflake" {
  role      = "ACCOUNTADMIN"
  warehouse = var.bootstrap_warehouse

  # snowflake_email_notification_integration is a preview resource in
  # provider ~>1.0 and requires this explicit opt-in.
  preview_features_enabled = ["snowflake_email_notification_integration_resource"]
}

module "database" {
  source = "../../../platform/terraform_modules/snowflake_database"

  name    = var.database_name
  schemas = ["RAW", "STAGING", "CORE", "MART", "AUDIT", "CONTROL"]

  retention_days = var.retention_days

  tags = {
    domain         = var.domain_tag
    environment    = var.environment
    classification = "confidential"
    owner          = var.owner_tag
  }

  tag_definition_schema = "CONTROL"
  comment               = "Trade domain data platform (${var.environment})"
}

module "resource_monitor" {
  source = "../../../platform/terraform_modules/resource_monitor"

  name               = "RM_${upper(var.environment)}"
  credit_quota       = var.resource_monitor_credit_quota
  notify_at_percents = [75, 90]
  suspend_at_percent = 100
  notify_users       = var.resource_monitor_notify_users
}

module "wh_ingest" {
  source = "../../../platform/terraform_modules/snowflake_warehouse"

  name              = "WH_INGEST"
  size              = "XSMALL"
  auto_suspend      = 60
  auto_resume       = true
  resource_monitor  = module.resource_monitor.name
  min_cluster_count = 1
  max_cluster_count = 1
  comment           = "Loader script + Stream/Task ingestion."

  tag_ids = module.database.tag_ids
  tags = {
    domain      = var.domain_tag
    environment = var.environment
    owner       = var.owner_tag
  }
}

module "wh_transform" {
  source = "../../../platform/terraform_modules/snowflake_warehouse"

  name              = "WH_TRANSFORM"
  size              = var.transform_warehouse_size
  auto_suspend      = 60
  auto_resume       = true
  resource_monitor  = module.resource_monitor.name
  min_cluster_count = var.transform_min_cluster_count
  max_cluster_count = var.transform_max_cluster_count
  scaling_policy    = var.transform_scaling_policy
  comment           = "Production dbt runs only. 10,000x scale-out is a max_cluster_count flip, not a redesign."

  tag_ids = module.database.tag_ids
  tags = {
    domain      = var.domain_tag
    environment = var.environment
    owner       = var.owner_tag
  }
}

module "wh_ci" {
  source = "../../../platform/terraform_modules/snowflake_warehouse"

  name              = "WH_CI"
  size              = "XSMALL"
  auto_suspend      = 60
  auto_resume       = true
  resource_monitor  = module.resource_monitor.name
  min_cluster_count = 1
  max_cluster_count = 1
  comment           = "Zero-copy clone builds, CI/PR runs, backfill/reprocessing — isolated from WH_TRANSFORM so neither can starve production transforms."

  tag_ids = module.database.tag_ids
  tags = {
    domain      = var.domain_tag
    environment = var.environment
    owner       = var.owner_tag
  }
}

# Dedicated warehouse for the Streamlit dashboard (REPORTER role) -- see
# docs/adr/0004-warehouse-workload-isolation.md's addendum. Ad hoc dashboard
# queries get their own warehouse rather than sharing WH_TRANSFORM, which
# that ADR reserves for production dbt runs specifically.
module "wh_report" {
  source = "../../../platform/terraform_modules/snowflake_warehouse"

  name              = "WH_REPORT"
  size              = "XSMALL"
  auto_suspend      = 60
  auto_resume       = true
  resource_monitor  = module.resource_monitor.name
  min_cluster_count = 1
  max_cluster_count = 1
  comment           = "Streamlit dashboard (REPORTER) — isolated from WH_TRANSFORM so ad hoc reporting queries can never contend with production transforms."

  tag_ids = module.database.tag_ids
  tags = {
    domain      = var.domain_tag
    environment = var.environment
    owner       = var.owner_tag
  }
}

module "role_loader" {
  source = "../../../platform/terraform_modules/snowflake_role"

  # granted_schema_privileges below only reference schema names as strings
  # (module.database.name + literal schema names), which gives Terraform no
  # resource-level dependency on snowflake_schema.this — without this, grants
  # can race ahead of schema creation. Force ordering explicitly.
  depends_on = [module.database]

  name     = "LOADER"
  database = module.database.name
  comment  = "Write RAW only."

  granted_schema_privileges = [
    { schema = "RAW", schema_privileges = ["USAGE"], table_privileges = ["INSERT"] },
  ]

  warehouse_usage  = [module.wh_ingest.name]
  granted_to_users = var.loader_users

  tag_ids = module.database.tag_ids
  tags    = { owner = var.owner_tag }
}

module "role_transformer" {
  source = "../../../platform/terraform_modules/snowflake_role"

  depends_on = [module.database]

  name     = "TRANSFORMER"
  database = module.database.name
  comment  = "Read RAW/STAGING, write CORE/AUDIT/MART/CONTROL."

  # CREATE TABLE/CREATE VIEW granted on every schema TRANSFORMER writes dbt
  # models into: dbt's table/incremental/view materializations issue their
  # own DDL, not just DML. CREATE FUNCTION supports the
  # source_system_priority() UDF (a real Snowflake function, not a Jinja
  # macro call, so it can appear as plain SQL inside a tie_break_columns
  # entry). RAW is deliberately excluded: TRANSFORMER never creates objects
  # there, only LOADER writes RAW at all.
  granted_schema_privileges = [
    { schema = "RAW", schema_privileges = ["USAGE"], table_privileges = ["SELECT"] },
    { schema = "STAGING", schema_privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW", "CREATE FUNCTION"], table_privileges = ["SELECT", "INSERT", "UPDATE", "DELETE"] },
    { schema = "CORE", schema_privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW", "CREATE FUNCTION"], table_privileges = ["SELECT", "INSERT", "UPDATE", "DELETE"] },
    # AUDIT is append-only by design — no UPDATE/DELETE.
    { schema = "AUDIT", schema_privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW"], table_privileges = ["SELECT", "INSERT"] },
    { schema = "MART", schema_privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW"], table_privileges = ["SELECT", "INSERT", "UPDATE", "DELETE"] },
    # CREATE ALERT for the native alerts (task-failure, data-quality,
    # staleness, reconciliation-mismatch) -- TRANSFORMER owns them, the same
    # ownership pattern as its CONSUME_TRADES_TASK.
    { schema = "CONTROL", schema_privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW", "CREATE ALERT"], table_privileges = ["SELECT", "INSERT", "UPDATE", "DELETE"] },
  ]

  # EXECUTE ALERT is account-level in Snowflake (like EXECUTE TASK) -- an
  # alert's owning role can't actually run it without this, independent of
  # the CREATE ALERT schema privilege above.
  account_privileges = ["EXECUTE ALERT"]

  # WH_TRANSFORM for TRANSFORMER's own dbt-style work; WH_INGEST because
  # the Stream/Task consumer runs on WH_INGEST and TRANSFORMER owns that
  # task. WH_CI: backfill_dag.py's `dbt build --target backfill` runs AS
  # TRANSFORMER (same production CORE/AUDIT/MART/CONTROL access -- a
  # backfill is a real production reprocessing run, not a CI-clone test,
  # so CI_SERVICE's clone-only scoping would be the wrong role) but ON
  # WH_CI, never WH_TRANSFORM (ADR 0004's hard constraint) -- warehouse
  # isolation here is about compute contention, not schema access, which
  # is why this is a warehouse_usage addition only, not a change to
  # granted_schema_privileges above.
  warehouse_usage  = [module.wh_transform.name, module.wh_ingest.name, module.wh_ci.name]
  granted_to_users = var.transformer_users

  tag_ids = module.database.tag_ids
  tags    = { owner = var.owner_tag }
}

# No dedicated MONITOR grant on RAW.TRADES_RAW: MONITOR isn't a valid
# privilege on a TABLE object. TRANSFORMER's existing SELECT (the
# schema-level grant above) is sufficient for
# INFORMATION_SCHEMA.COPY_HISTORY() -- see monitoring_views.sql's
# V_COPY_LOAD_ERRORS view.

# SNOWFLAKE.USAGE_VIEWER is Snowflake's built-in, least-privilege
# database role for ACCOUNT_USAGE.QUERY_HISTORY / WAREHOUSE_METERING_HISTORY
# (monitoring_views.sql) -- narrower than granting ACCOUNTADMIN or the
# legacy account-wide IMPORTED PRIVILEGES on the SNOWFLAKE database.
#
# NOT Terraform-managed: `snowflake_grant_database_role` reproducibly fails
# with "Provider produced inconsistent result after apply" for a BUILT-IN
# database role from the shared SNOWFLAKE database specifically -- a
# genuine provider bug in reading back this grant, not a config error; a
# user-defined database role in a regular database doesn't hit this.
# Applied once via snowflake_setup/bootstrap.sql's own
# `GRANT DATABASE ROLE SNOWFLAKE.USAGE_VIEWER TO ROLE TRANSFORMER;` instead
# -- the underlying GRANT works fine, only this provider resource's apply
# cycle doesn't. Revisit once the provider fixes this (see README.md's
# "Known Limitations").

module "role_reporter" {
  source = "../../../platform/terraform_modules/snowflake_role"

  depends_on = [module.database]

  name     = "REPORTER"
  database = module.database.name
  comment  = "Read MART, for Streamlit; read CORE for the masking-policy proof, both subject to masking."

  # CORE added here so "querying CORE.TRADES_CURRENT.notional/.counterparty
  # as REPORTER returns masked values" is testable at all -- the masking
  # policy (snowflake_setup/masking_policies.sql), not the absence of a
  # grant, is what's supposed to protect the confidential columns.
  #
  # AUDIT/CONTROL: USAGE only here (table_privileges left empty) -- the
  # dashboard reads exactly one table in each (REJECTED_TRADES,
  # PIPELINE_RUN_LOG), granted explicitly below rather than schema-wide
  # ALL/FUTURE TABLES, consistent with REPORTER's existing least-privilege
  # posture (it doesn't get blanket read on every AUDIT/CONTROL table just
  # because it needs these two).
  granted_schema_privileges = [
    { schema = "MART", schema_privileges = ["USAGE"], table_privileges = ["SELECT"] },
    { schema = "CORE", schema_privileges = ["USAGE"], table_privileges = ["SELECT"] },
    { schema = "AUDIT", schema_privileges = ["USAGE"], table_privileges = [] },
    { schema = "CONTROL", schema_privileges = ["USAGE"], table_privileges = [] },
  ]

  warehouse_usage  = [module.wh_report.name]
  granted_to_users = var.reporter_users

  tag_ids = module.database.tag_ids
  tags    = { owner = var.owner_tag }
}

# Table-specific SELECT for the Streamlit dashboard's two non-MART/CORE
# reads. REJECTED_TRADES also carries confidential columns -- masked for
# REPORTER the same as CORE.TRADES_CURRENT, see masking_policies.sql.
#
# Ordering dependency: unlike the ALL/FUTURE TABLES grants the snowflake_role
# module issues elsewhere, a table-specific grant needs the table to already
# exist -- these two are created by dbt runs, not Terraform, so this
# `terraform apply` must happen after trades_current.sql has run at least
# once, same dependency masking_policies.sql already has.
resource "snowflake_grant_privileges_to_account_role" "reporter_rejected_trades_select" {
  account_role_name = module.role_reporter.name
  privileges        = ["SELECT"]

  on_schema_object {
    object_type = "TABLE"
    object_name = "\"${module.database.name}\".\"AUDIT\".\"REJECTED_TRADES\""
  }
}

resource "snowflake_grant_privileges_to_account_role" "reporter_pipeline_run_log_select" {
  account_role_name = module.role_reporter.name
  privileges        = ["SELECT"]

  on_schema_object {
    object_type = "TABLE"
    object_name = "\"${module.database.name}\".\"CONTROL\".\"PIPELINE_RUN_LOG\""
  }
}

module "role_ci_service" {
  source = "../../../platform/terraform_modules/snowflake_role"

  depends_on = [module.database]

  name     = "CI_SERVICE"
  database = module.database.name
  comment  = "Scoped to CI-cloned schemas only; uses WH_CI exclusively."

  # No standing grants on the live RAW/STAGING/CORE/MART/AUDIT/CONTROL
  # schemas: the zero-copy clone tooling grants this role privileges on the
  # cloned CI-only schema it creates per run, not on production data.
  #
  # DBT_COMMON_TEST is the one deliberate exception: it's a throwaway
  # package-test schema, not trade-domain data, and
  # assert_raises_without_tiebreak.sh needs to run from CI on WH_CI, never
  # WH_TRANSFORM (ADR 0004's hard constraint).
  # Ordering dependency: created by snowflake_setup/dbt_common_test_schema_ddl.sql,
  # not this module -- must already exist at apply time, same pattern
  # as the table-specific grants below.
  granted_schema_privileges = [
    { schema = "DBT_COMMON_TEST", schema_privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW"], table_privileges = ["SELECT", "INSERT", "UPDATE", "DELETE"] },
  ]

  warehouse_usage  = [module.wh_ci.name]
  granted_to_users = var.ci_service_users

  tag_ids = module.database.tag_ids
  tags    = { owner = var.owner_tag }
}

# Account-level EMAIL notification integration, the delivery mechanism
# every native ALERT in snowflake_setup/native_alerts.sql calls via
# SYSTEM$SEND_EMAIL. A global (account-scoped) object like the database/
# warehouses above -- created once by this same ACCOUNTADMIN bootstrap apply,
# not a per-alert resource. Each address in allowed_recipients must also have
# a *verified* email on its Snowflake user (Snowsight -> user preferences) or
# SYSTEM$SEND_EMAIL fails at call time -- Terraform can't verify that for you.
resource "snowflake_email_notification_integration" "alerts" {
  name               = "TRADE_PLATFORM_ALERTS"
  enabled            = true
  allowed_recipients = var.alert_notification_emails
  comment            = "Native alerts (task failure, data quality, staleness, reconciliation mismatch)."
}

resource "snowflake_grant_privileges_to_account_role" "transformer_alert_integration_usage" {
  account_role_name = module.role_transformer.name
  privileges        = ["USAGE"]

  on_account_object {
    # Provider's on_account_object.object_type enum uses "INTEGRATION",
    # not "NOTIFICATION INTEGRATION" (SHOW INTEGRATIONS' own display name).
    # `terraform validate` doesn't check this enum, only `terraform plan`
    # does, against the provider's schema.
    object_type = "INTEGRATION"
    object_name = snowflake_email_notification_integration.alerts.name
  }
}
