# Setting Up a Snowflake Trial Account for This Project

This project's Terraform (`domains/trade_platform/terraform/`) provisions
everything (database, schemas, warehouses, roles, resource monitor) via the
`snowflakedb/snowflake` provider. You need a Snowflake account and
`ACCOUNTADMIN`-capable credentials to run the one-time bootstrap apply.

## 1. Create a trial account

1. Go to https://signup.snowflake.com/ and sign up for a 30-day free trial
   (any cloud/region is fine; pick the one closest to you for latency).
2. Choose the **Enterprise** edition trial if offered — it's required for
   some governance features this project uses (tag-based masking
   policies). Standard edition works for the account foundation alone.
3. After signup, note your **account identifier**. Snowflake's newer account
   identifier format is `<organization_name>-<account_name>`, both shown in
   the Snowsight UI under Admin → Accounts, or in the trial welcome email.

## 2. Create a dedicated Terraform bootstrap user (recommended)

Using the default trial admin user directly is fine for a short-lived trial,
but if you'd rather not use it long-term:

```sql
-- Run as the trial account's default admin user (ACCOUNTADMIN role)
CREATE USER tf_bootstrap
  PASSWORD = '<a strong, generated password>'
  DEFAULT_ROLE = ACCOUNTADMIN
  MUST_CHANGE_PASSWORD = FALSE;

GRANT ROLE ACCOUNTADMIN TO USER tf_bootstrap;
```

## 3. Export credentials as environment variables — never commit these

The `snowflakedb/snowflake` Terraform provider (~> 1.0, pinned in
`domains/trade_platform/terraform/main.tf`) reads these from the environment;
`profiles/profiles.yml.template` (dbt) follows the same
convention for the dbt side. Add these to your shell profile or a local
untracked `.env` you `source` — **not** to any file tracked by git
(`.gitignore` already excludes `.env` and `profiles/profiles.yml`).

```bash
export SNOWFLAKE_ORGANIZATION_NAME="<your_organization_name>"
export SNOWFLAKE_ACCOUNT_NAME="<your_account_name>"
export SNOWFLAKE_USER="tf_bootstrap"
export SNOWFLAKE_PASSWORD="<the password from step 2>"
# Alternative to password auth — key-pair auth (recommended beyond a trial):
# export SNOWFLAKE_PRIVATE_KEY="$(cat /path/to/rsa_key.p8)"
```

## 4. Run the Terraform bootstrap

```bash
cd domains/trade_platform/terraform
terraform init
terraform plan  -var-file=../../../environments/dev.tfvars
terraform apply -var-file=../../../environments/dev.tfvars   # asks for confirmation
```

## 5. Verify

```sql
SHOW SCHEMAS IN DATABASE TRADE_PLATFORM;       -- expect 6 rows
SHOW WAREHOUSES;                                -- expect WH_INGEST/WH_TRANSFORM/WH_CI, auto_suspend=60
SHOW ROLES LIKE 'LOADER';                       -- and TRANSFORMER/REPORTER/CI_SERVICE

-- Use INFORMATION_SCHEMA.TAG_REFERENCES (real-time), not
-- SNOWFLAKE.ACCOUNT_USAGE.TAG_REFERENCES — the ACCOUNT_USAGE view has up to
-- ~2 hours of replication latency and will show 0 rows right after apply.
USE DATABASE TRADE_PLATFORM;
SELECT * FROM TABLE(INFORMATION_SCHEMA.TAG_REFERENCES('TRADE_PLATFORM', 'DATABASE'));
SELECT * FROM TABLE(INFORMATION_SCHEMA.TAG_REFERENCES('TRADE_PLATFORM.RAW', 'SCHEMA'));
```

## Fallback: no Terraform available

If Terraform itself is unavailable, `snowflake_setup/bootstrap.sql` produces
an equivalent, functionally identical object set — run it directly as
`ACCOUNTADMIN` in a Snowsight worksheet or via `snowsql`:

```bash
snowsql -a "<org>-<account>" -u tf_bootstrap -f snowflake_setup/bootstrap.sql
```
