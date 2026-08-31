# Setup and Execution Guide

A top-to-bottom walkthrough for someone with no prior exposure to this
repo. Follow the steps in order — each one depends on the previous having
actually succeeded, not just been read. See
[`design_decisions.md`](design_decisions.md) for *why* each piece is built
the way it is; this guide is only the *how*.

## Prerequisites

| Requirement | Version / notes | Where to get it |
|---|---|---|
| Snowflake trial account | Standard or Enterprise edition | [signup.snowflake.com](https://signup.snowflake.com) — pick "AI Data Cloud For Enterprise" at signup |
| Docker | Any recent version, with Compose v2 | [docker.com](https://www.docker.com/) — required for the pinned dbt image and local Airflow |
| Terraform | `~> 1.9` (pinned in `.github/workflows/terraform.yml`) | [terraform.io](https://developer.hashicorp.com/terraform/install) |
| Python | 3.11+ recommended (matches the pinned Docker image's 3.12; avoids deprecation warnings some dependencies emit under older 3.9/3.10 interpreters) | Your OS package manager |
| GitHub account | — | Needed for Step 9 (the case study requires a **public** repo) |

**Environment variables** (never committed — `profiles/profiles.yml` and
`.env` are both gitignored):

| Variable | Used by | Notes |
|---|---|---|
| `SNOWFLAKE_ORGANIZATION_NAME` | Terraform, all Python scripts, dbt | From your trial account's URL: `https://<org>-<account>.snowflakecomputing.com` |
| `SNOWFLAKE_ACCOUNT_NAME` | Same as above | Same URL, the second segment |
| `SNOWFLAKE_USER` | All of the above | The user Terraform's `ACCOUNTADMIN` bootstrap runs as, and (via `--role`) the day-to-day pipeline identity |
| `SNOWFLAKE_PASSWORD` | All of the above | Or use `SNOWFLAKE_PRIVATE_KEY` (raw key content, Python scripts) / `SNOWFLAKE_PRIVATE_KEY_PATH` (file path, dbt-snowflake's own convention) for key-pair auth |
| `ALERT_EMAIL` | Airflow DAGs, `scripts/run_sql.py` (substitutes `{{ALERT_EMAIL}}` in `native_alerts.sql`) | Where task-failure/alert emails go (both Airflow-side and Snowflake-native) |
| `TF_VAR_alert_notification_emails` | Terraform | Same recipient(s), as a JSON list string (e.g. `'["you@example.com"]'`) — Terraform's own env-var convention, used instead of a tracked `.tfvars` entry since this repo is public. Must also be a *verified* email on that Snowflake user |
| `FRESHNESS_SLA_MINUTES` | `freshness_monitor_dag.py` and `native_alerts.sql` (both read the same name) | Optional; defaults to `120` in both places if unset |
| `REJECTION_RATE_THRESHOLD` | `native_alerts.sql` | Optional; defaults to `0.05` (5%) if unset |

## Configuration — do this before Step 1

Two files, both gitignored, both required before anything else in this
guide will run:

**1. `.env`** (repo root) — holds every variable from the table above.
Create it once:
```bash
cat > .env <<'EOF'
export SNOWFLAKE_ORGANIZATION_NAME=<your_organization_name>
export SNOWFLAKE_ACCOUNT_NAME=<your_account_name>
export SNOWFLAKE_USER=<your_user>
export SNOWFLAKE_PASSWORD=<your_password>   # or export SNOWFLAKE_PRIVATE_KEY instead
export ALERT_EMAIL=<a *verified* email on that Snowflake user>
export TF_VAR_alert_notification_emails='["<same email as ALERT_EMAIL>"]'
EOF
```
Then, in every new terminal session, before running any command in this
guide:
```bash
set -a; source .env; set +a
```
`set -a` marks every variable `source` sets for export, so Terraform,
dbt, Docker, and the Python scripts all inherit them as subprocesses;
`set +a` turns that back off afterward so it doesn't leak into unrelated
commands in the same shell. `FRESHNESS_SLA_MINUTES` and
`REJECTION_RATE_THRESHOLD` are optional — add them to `.env` too only if
you want non-default values.

**2. `profiles/profiles.yml`** — dbt's connection profile, shared by both
dbt projects in this repo (`platform/dbt_common` and
`domains/trade_platform/dbt_project`, selected via the `DBT_PROFILES_DIR`
variable each step below sets). Copy it from the tracked template once:
```bash
cp profiles/profiles.yml.template profiles/profiles.yml
```
The template reads every credential from the `.env` variables above via
dbt's own `env_var(...)` — there's nothing to hand-edit in it. Re-run this
`cp` any time `profiles.yml.template` changes (see the Troubleshooting
table below).

## Step 1 — Foundation

```bash
# Build the pinned image (or: scripts/build.sh)
docker build -t trade-platform .
docker run --rm trade-platform --version   # confirm dbt-core/dbt-snowflake report 1.9.4

# Run validate.sh inside the built image before ever touching Terraform.
# --user matches the container to your own UID/GID -- the image's baked-in
# dbtuser otherwise can't write into this bind-mounted directory on Linux
# (macOS's Docker Desktop usually masks this; a real Linux host won't).
docker run --rm -v "$(pwd)":/workspace -w /workspace \
  --user "$(id -u):$(id -g)" -e HOME=/tmp \
  -e SNOWFLAKE_ORGANIZATION_NAME -e SNOWFLAKE_ACCOUNT_NAME -e SNOWFLAKE_USER -e SNOWFLAKE_PASSWORD \
  --entrypoint bash trade-platform -c "scripts/validate.sh"

# Provision the account
cd domains/trade_platform/terraform
terraform init
terraform plan -var-file=../../../environments/dev.tfvars
terraform apply -var-file=../../../environments/dev.tfvars
```

If you'd rather not use Terraform, `snowflake_setup/bootstrap.sql` (run
once as `ACCOUNTADMIN`) produces the same object set — see that file's own
header comment.

**Verify** (as `ACCOUNTADMIN` or any provisioned role, in Snowsight):
```sql
SHOW SCHEMAS IN DATABASE TRADE_PLATFORM;   -- RAW, STAGING, CORE, MART, AUDIT, CONTROL
SHOW WAREHOUSES;                            -- WH_INGEST, WH_TRANSFORM, WH_CI, WH_REPORT
SHOW ROLES LIKE '%LOADER%' UNION ALL SHOW ROLES LIKE '%TRANSFORMER%'
  UNION ALL SHOW ROLES LIKE '%REPORTER%' UNION ALL SHOW ROLES LIKE '%CI_SERVICE%';
```

## Step 2 — `dbt_common` sanity check

```bash
cd platform/dbt_common
export DBT_PROFILES_DIR=../../profiles   # profiles.yml itself was copied in Configuration, above
dbt deps
dbt run --select synthetic_versioned_entity_test_model
dbt test
```
This proves the `merge_versioned_entity` macro is genuinely
domain-agnostic *before* any trade-specific code depends on it.

## Step 3 — Generate & inspect test data

```bash
cd domains/trade_platform/data_generator
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt   # once
.venv/bin/python generate_trades.py --count 500
```
Open the printed manifest path and inspect `scenario_breakdown` — it
should show a mix of accept/reject/tie-break/duplicate scenarios, not just
500 uniform valid trades.

## Step 4 — Load & native processing

```bash
.venv/bin/python load_to_snowflake.py --file output/<batch_id>.jsonl
```
Then, as `TRANSFORMER` (Snowsight or `scripts/run_sql.py --role
TRANSFORMER --warehouse WH_INGEST`):
```sql
EXECUTE TASK RAW.CONSUME_TRADES_TASK;
-- poll TASK_HISTORY until SUCCEEDED (EXECUTE TASK is asynchronous)
SELECT COUNT(*) FROM RAW.TRADES_RAW WHERE batch_id = '<batch_id>';
SELECT COUNT(*) FROM STAGING.TRADES_STAGED WHERE batch_id = '<batch_id>';
```
Counts should match minus any rows that landed in `RAW.TRADES_QUARANTINE`
(contract violations).

## Step 5 — Transform

```bash
cd domains/trade_platform/dbt_project
export DBT_PROFILES_DIR=../../../profiles
dbt deps
dbt build --exclude tag:negative_test
```
Compare `CORE.TRADES_CURRENT` / `AUDIT.REJECTED_TRADES` row counts and
`rejection_code` distribution against the manifest's `scenario_breakdown`
— they should agree.

## Step 6 — Orchestrate end to end

```bash
cd domains/trade_platform/orchestration
export AIRFLOW_UID=50000   # Linux only; leave unset on macOS/Windows, see docker-compose.yml's header comment
docker compose up airflow-init
docker compose up -d airflow-scheduler airflow-webserver
```
Open `http://localhost:8080` (default `admin`/`admin`), unpause and
trigger `trade_pipeline_dag`, confirm every task goes green. Separately
trigger `freshness_monitor_dag` and confirm its one task succeeds (proving
it can actually reach Snowflake, independent of the main DAG). Also unpause
`expire_sweep_dag` (scheduled `@daily`) — it flips `CORE.TRADES_CURRENT`
rows from `ACTIVE` to `EXPIRED` once their `maturity_date` passes; trigger
it manually once to confirm it runs, since its own schedule won't fire
again for up to 24 hours.

## Step 7 — Observe

```sql
-- as TRANSFORMER
SELECT * FROM CONTROL.V_QUERY_FAILURES;
SELECT * FROM CONTROL.V_TASK_FAILURES;
SELECT * FROM CONTROL.V_COPY_LOAD_ERRORS;
SELECT * FROM CONTROL.V_WAREHOUSE_CREDIT_USAGE;
SELECT * FROM CONTROL.V_PIPELINE_FRESHNESS_AND_SUCCESS;
SHOW ALERTS;   -- ALERT_TASK_FAILURE, ALERT_HIGH_REJECTION_RATE, ALERT_DATA_STALENESS, ALERT_RECONCILIATION_MISMATCH
```

## Step 8 — Visualize

```bash
cd domains/trade_platform/streamlit_app
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt   # once
.venv/bin/streamlit run app.py
```
Compare the dashboard's status counts against a direct
`SELECT status, COUNT(*) FROM CORE.TRADES_CURRENT GROUP BY status` run at
the same instant.

## Step 9 — Publish & CI

```bash
git init   # if not already
git remote add origin <your public GitHub repo URL>
git push -u origin main
```
Configure repo secrets (`SNOWFLAKE_ORGANIZATION_NAME`,
`SNOWFLAKE_ACCOUNT_NAME`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD` or
`SNOWFLAKE_PRIVATE_KEY`) and create a `production` Environment with a
required reviewer (Settings → Environments — needed for
`terraform.yml`'s apply gate). Open a PR touching a file under
`domains/trade_platform/dbt_project/`, confirm `CI - Trade Platform` runs
against an isolated clone and reports pass/fail on the PR.

## Step 10 — Backfill / late-arrival reprocessing

```bash
.venv/bin/python generate_trades.py --late-for-date 2026-08-01 --count 50
.venv/bin/python load_to_snowflake.py --file output/<late_batch_id>.jsonl
```
Then, with the Airflow stack from Step 6 still running:
```bash
docker compose exec -T airflow-scheduler airflow dags unpause backfill_dag
docker compose exec -T airflow-scheduler airflow dags trigger backfill_dag \
  --conf '{"target_trade_date": "2026-08-01"}'
```
Confirm all four tasks go green, and that
`CONTROL.RECONCILIATION_LOG`/`CONTROL.V_WAREHOUSE_CREDIT_USAGE` show the
backfill's activity attributed to `WH_CI`, not `WH_TRANSFORM`.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `COPY INTO` reports 0 rows loaded | Wrong stage path, or the file was already loaded once (Snowflake's default load-history skip-by-filename) | Check `RAW.INTERNAL_STAGE`'s path; re-run with a new file name or `--replay-file` to intentionally test dedup |
| Task never fires / stays `SCHEDULED` | Warehouse suspended and hasn't auto-resumed yet, or `SYSTEM$STREAM_HAS_DATA` is false (nothing new to consume) | `ALTER WAREHOUSE WH_INGEST RESUME`; check the stream actually has unread rows |
| `dbt build` fails with "profile has changed" or missing target | `profiles/profiles.yml` wasn't regenerated after a template update | `cp profiles/profiles.yml.template profiles/profiles.yml` |
| `AirflowConfigException: uid not found` on macOS | `AIRFLOW_UID` was set to the host's real UID (e.g. 501), which doesn't exist in the Linux-based image | Leave `AIRFLOW_UID` **unset** on macOS/Windows — the compose file's own `50000` default is correct there |
| CI's `dbt build --target ci` fails with a profile/role error | `CI_SERVICE` grants weren't applied, or the ephemeral schema wasn't cloned first | Re-run `terraform apply`; confirm `clone_environment.sh` ran before the build step |
| Streamlit app raises immediately | `SNOWFLAKE_*` env vars not exported in the shell `streamlit run` was launched from | Export them in the same shell, not a different terminal tab |
| `backfill_dag`'s `acquire_lock` always fails | A prior run crashed before `release_lock` ran (rare — `trigger_rule=ALL_DONE` is meant to prevent this) | `DELETE FROM CONTROL.BACKFILL_LOCK WHERE target_trade_date = '<date>'` manually |

## Teardown

This is a free-trial account — stop credit consumption when you're done:
```bash
cd domains/trade_platform/terraform
terraform destroy -var-file=../../../environments/dev.tfvars
```
Or, without destroying state: `ALTER WAREHOUSE <name> SUSPEND;` each of
`WH_INGEST`/`WH_TRANSFORM`/`WH_CI`/`WH_REPORT`, and/or
`DROP DATABASE TRADE_PLATFORM;` to remove everything.
