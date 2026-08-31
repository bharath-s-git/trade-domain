#!/usr/bin/env bash
# Offline end-to-end verification gate: everything that can be checked
# without live Snowflake credentials, in one script. Consolidates the
# individual checks (terraform validate, dbt parse, Docker build, Python
# syntax) that were previously run by hand, one at a time, during
# development into a single pre-commit/pre-push gate.
#
# Usage: scripts/dry_run.sh
# Optional: RUN_AIRFLOW_CHECK=1 scripts/dry_run.sh
#   Also brings up the local Airflow stack (Postgres + scheduler, dummy
#   Snowflake credentials) and confirms all three DAGs import without error.
#   Off by default -- it's the slowest check here by a wide margin (image
#   pull, pip install inside the container, Postgres startup) and needs
#   docker-compose + free ports 8080/8974, unlike everything else in this
#   script.
set -uo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

PASS=()
FAIL=()

section() {
  echo
  echo "=== $1 ==="
}

record() {
  local label="$1" status="$2"
  if [[ "$status" -eq 0 ]]; then
    PASS+=("$label")
    echo "PASS: $label"
  else
    FAIL+=("$label")
    echo "FAIL: $label"
  fi
}

# ------------------------------------------------------------------
# 1. Terraform
# ------------------------------------------------------------------
section "Terraform fmt + validate"
if command -v terraform >/dev/null 2>&1; then
  (cd domains/trade_platform/terraform && terraform fmt -check -recursive)
  record "terraform fmt -check" $?
  (cd domains/trade_platform/terraform && terraform init -backend=false -input=false >/tmp/tf_init.log 2>&1 && terraform validate)
  record "terraform validate" $?
else
  echo "terraform not on PATH, skipping."
  record "terraform (skipped, not installed)" 0
fi

# ------------------------------------------------------------------
# 2. dbt deps + parse (both projects)
# ------------------------------------------------------------------
dbt_parse() {
  local dir="$1" profiles_dir="$2" label="$3"
  local python_bin="$dir/.venv/bin/dbt"
  if [[ ! -x "$python_bin" ]]; then
    echo "$label: no local .venv/bin/dbt found, skipping."
    record "$label (skipped, no venv)" 0
    return
  fi
  (cd "$dir" && DBT_PROFILES_DIR="$profiles_dir" "./.venv/bin/dbt" deps >/tmp/dbt_deps_"$(basename "$dir")".log 2>&1)
  record "$label: dbt deps" $?
  (cd "$dir" && \
    SNOWFLAKE_ORGANIZATION_NAME="${SNOWFLAKE_ORGANIZATION_NAME:-dryrun}" \
    SNOWFLAKE_ACCOUNT_NAME="${SNOWFLAKE_ACCOUNT_NAME:-dryrun}" \
    SNOWFLAKE_USER="${SNOWFLAKE_USER:-dryrun}" \
    SNOWFLAKE_PASSWORD="${SNOWFLAKE_PASSWORD:-dryrun}" \
    DBT_PROFILES_DIR="$profiles_dir" "./.venv/bin/dbt" parse)
  record "$label: dbt parse" $?
}

section "dbt_common"
dbt_parse "platform/dbt_common" "../../profiles" "dbt_common"

section "trade_platform dbt_project"
dbt_parse "domains/trade_platform/dbt_project" "../../../profiles" "dbt_project"

# ------------------------------------------------------------------
# 3. sqlfluff lint (best-effort -- not a pinned dependency of this repo)
# ------------------------------------------------------------------
section "sqlfluff lint"
SQLFLUFF=""
for candidate in "$(command -v sqlfluff 2>/dev/null)" \
  "$REPO_ROOT/platform/dbt_common/.venv/bin/sqlfluff" \
  "$REPO_ROOT/domains/trade_platform/dbt_project/.venv/bin/sqlfluff"; do
  if [[ -n "$candidate" && -x "$candidate" ]]; then
    SQLFLUFF="$candidate"
    break
  fi
done
if [[ -n "$SQLFLUFF" ]]; then
  "$SQLFLUFF" lint --dialect snowflake snowflake_setup/ \
    platform/dbt_common/models platform/dbt_common/macros \
    domains/trade_platform/dbt_project/models
  record "sqlfluff lint" $?
else
  echo "sqlfluff not installed anywhere in this repo's venvs -- not a pinned dependency here, skipping."
  record "sqlfluff (skipped, not installed)" 0
fi

# ------------------------------------------------------------------
# 4. Docker image build + version check
# ------------------------------------------------------------------
section "Docker build"
if command -v docker >/dev/null 2>&1; then
  docker build -t trade-platform:dry-run . >/tmp/docker_build.log 2>&1
  record "docker build ." $?
  docker run --rm trade-platform:dry-run --version >/tmp/docker_version.log 2>&1
  record "docker run trade-platform --version" $?
else
  echo "docker not on PATH, skipping."
  record "docker (skipped, not installed)" 0
fi

# ------------------------------------------------------------------
# 5. Python syntax check on every tracked .py file
# ------------------------------------------------------------------
section "Python syntax (py_compile)"
if command -v git >/dev/null 2>&1 && git -C "$REPO_ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  PY_FILES=$(git -C "$REPO_ROOT" ls-files '*.py')
else
  PY_FILES=$(find "$REPO_ROOT" -name '*.py' -not -path '*/.venv/*')
fi
if [[ -n "$PY_FILES" ]]; then
  # shellcheck disable=SC2086
  python3 -m py_compile $PY_FILES
  record "py_compile (all tracked .py files)" $?
else
  echo "No .py files found."
  record "py_compile (no files found)" 0
fi

# ------------------------------------------------------------------
# 6. Optional: Airflow DAG import-error check
# ------------------------------------------------------------------
section "Airflow DAG import errors (optional)"
if [[ "${RUN_AIRFLOW_CHECK:-0}" == "1" ]]; then
  if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
    ORCH_DIR="$REPO_ROOT/domains/trade_platform/orchestration"
    (
      cd "$ORCH_DIR" && \
      SNOWFLAKE_ORGANIZATION_NAME=dryrun SNOWFLAKE_ACCOUNT_NAME=dryrun \
      SNOWFLAKE_USER=dryrun SNOWFLAKE_PASSWORD=dryrun ALERT_EMAIL=dryrun@example.com \
      docker compose up airflow-init && \
      SNOWFLAKE_ORGANIZATION_NAME=dryrun SNOWFLAKE_ACCOUNT_NAME=dryrun \
      SNOWFLAKE_USER=dryrun SNOWFLAKE_PASSWORD=dryrun ALERT_EMAIL=dryrun@example.com \
      docker compose run --rm airflow-scheduler airflow dags list-import-errors
    )
    IMPORT_STATUS=$?
    (cd "$ORCH_DIR" && docker compose down -v >/tmp/compose_down.log 2>&1)
    record "airflow dags list-import-errors" $IMPORT_STATUS
  else
    echo "docker compose not available, skipping."
    record "airflow check (skipped, docker compose unavailable)" 0
  fi
else
  echo "Skipped by default (slow: image pull + pip install + Postgres startup)."
  echo "Run with RUN_AIRFLOW_CHECK=1 scripts/dry_run.sh to include it."
fi

# ------------------------------------------------------------------
# Summary
# ------------------------------------------------------------------
echo
echo "=================================================="
echo "Dry run summary: ${#PASS[@]} passed, ${#FAIL[@]} failed"
if [[ ${#FAIL[@]} -gt 0 ]]; then
  echo "Failed checks:"
  for f in "${FAIL[@]}"; do echo "  - $f"; done
  exit 1
fi
echo "All checks passed."
exit 0
