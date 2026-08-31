#!/usr/bin/env bash
# Live-credential regression suite -- thin wrapper around
# scripts/regression_test.py (see that file's own docstring for what each
# check actually does and why).
#
# Requires the same SNOWFLAKE_* env vars every other live script in this
# repo uses (SNOWFLAKE_ORGANIZATION_NAME, SNOWFLAKE_ACCOUNT_NAME,
# SNOWFLAKE_USER, SNOWFLAKE_PASSWORD or SNOWFLAKE_PRIVATE_KEY). Run against
# a dev/trial account -- this generates real batches and briefly holds
# CONTROL.BACKFILL_LOCK for today's date and a recent historical date.
#
# Usage:
#   scripts/regression_test.sh
#   scripts/regression_test.sh --skip lock-blocking,masking
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

for var in SNOWFLAKE_ORGANIZATION_NAME SNOWFLAKE_ACCOUNT_NAME SNOWFLAKE_USER; do
  if [[ -z "${!var:-}" ]]; then
    echo "error: $var is not set -- this script needs live Snowflake credentials, same convention as every other script in this repo." >&2
    exit 1
  fi
done
if [[ -z "${SNOWFLAKE_PASSWORD:-}" && -z "${SNOWFLAKE_PRIVATE_KEY:-}" ]]; then
  echo "error: neither SNOWFLAKE_PASSWORD nor SNOWFLAKE_PRIVATE_KEY is set." >&2
  exit 1
fi

if [[ ! -f "$REPO_ROOT/profiles/profiles.yml" ]]; then
  cp "$REPO_ROOT/profiles/profiles.yml.template" "$REPO_ROOT/profiles/profiles.yml"
fi

LOCAL_VENV_PYTHON="$REPO_ROOT/domains/trade_platform/data_generator/.venv/bin/python"
if [[ -x "$LOCAL_VENV_PYTHON" ]]; then
  PYTHON="$LOCAL_VENV_PYTHON"
elif command -v python3 >/dev/null 2>&1; then
  PYTHON="$(command -v python3)"
else
  echo "error: no usable Python found (neither $LOCAL_VENV_PYTHON nor python3 on PATH)." >&2
  exit 1
fi

TRADE_DBT_PROJECT_DIR="$REPO_ROOT/domains/trade_platform/dbt_project"
if [[ ! -x "$TRADE_DBT_PROJECT_DIR/.venv/bin/dbt" ]]; then
  echo "error: $TRADE_DBT_PROJECT_DIR/.venv/bin/dbt not found -- set up that venv first (see docs/setup_and_execution_guide.md)." >&2
  exit 1
fi
export PATH="$TRADE_DBT_PROJECT_DIR/.venv/bin:$PATH"

"$PYTHON" "$REPO_ROOT/scripts/regression_test.py" "$@"
