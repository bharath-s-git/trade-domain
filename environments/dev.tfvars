environment = "dev"

retention_days = {
  RAW     = 1
  STAGING = 1
  CORE    = 1
  MART    = 1
  AUDIT   = 90
  CONTROL = 30
}

resource_monitor_credit_quota = 25
transform_warehouse_size      = "XSMALL"

# tf_bootstrap is also the identity used to run load_to_snowflake.py/dbt
# locally for now — same shortcut noted in TODO.md's service-account entry.
# Session privileges are still bounded by --role LOADER/TRANSFORMER/REPORTER
# at connect time, so the account foundation's negative-privilege
# guarantees still hold.
loader_users      = ["TF_BOOTSTRAP"]
transformer_users = ["TF_BOOTSTRAP"]
# Needed to test the masking policies (REPORTER should see masked values).
reporter_users = ["TF_BOOTSTRAP"]
# Needed to run scripts/clone_environment.sh.
ci_service_users = ["TF_BOOTSTRAP"]

# Intentionally NOT set here -- this file is tracked (not gitignored),
# and this repo ends up in a public GitHub repo. Set it instead
# via Terraform's own TF_VAR_<name> convention: add
#   export TF_VAR_alert_notification_emails='["you@example.com"]'
# to your gitignored .env (same file ALERT_EMAIL already lives in), then
# `source .env` before running terraform plan/apply. Verify that same
# email on your Snowflake user (Snowsight -> Profile -> Email) -- an
# unverified recipient makes SYSTEM$SEND_EMAIL fail silently at alert-fire
# time even though the alert itself runs and logs correctly.
