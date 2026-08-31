#!/usr/bin/env bash
# Zero-copy clone of TRADE_PLATFORM.REFERENCE_SNAPSHOT into a new schema,
# for CI/dev ephemeral use. Runs as CI_SERVICE on WH_CI exclusively — never
# WH_TRANSFORM, per the account foundation's warehouse-isolation design
# (ADR 0004): a clone build must never be able to queue behind or starve a
# live production transform.
#
# Usage:
#   scripts/clone_environment.sh <target_schema_name>          # clone
#   scripts/clone_environment.sh <target_schema_name> --drop    # teardown
#
# Requires snowflake_setup/reference_snapshot.sql already applied, and the
# connecting user (SNOWFLAKE_USER) granted CI_SERVICE.

set -euo pipefail

TARGET_SCHEMA="${1:-}"
if [[ -z "$TARGET_SCHEMA" ]]; then
  echo "Usage: $0 <target_schema_name> [--drop]" >&2
  exit 1
fi

# Guards against SQL injection via a malformed/malicious argument — this
# gets spliced directly into a SQL statement below.
if [[ ! "$TARGET_SCHEMA" =~ ^[A-Za-z][A-Za-z0-9_]*$ ]]; then
  echo "error: target_schema_name must be alphanumeric/underscore, starting with a letter: $TARGET_SCHEMA" >&2
  exit 1
fi

DROP_MODE=false
if [[ "${2:-}" == "--drop" ]]; then
  DROP_MODE=true
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN_SQL="$REPO_ROOT/scripts/run_sql.py"

# Prefer the local dev venv if it exists (unchanged local workflow),
# else fall back to python3 on PATH -- inside the repo's pinned Docker
# image (where this script runs during CI, see reusable-dbt-ci.yml), that venv
# was never created, but snowflake-connector-python/cryptography are
# already present there transitively via dbt-snowflake's own install (see
# requirements.txt's comment).
LOCAL_VENV_PYTHON="$REPO_ROOT/domains/trade_platform/data_generator/.venv/bin/python"
if [[ -x "$LOCAL_VENV_PYTHON" ]]; then
  PYTHON="$LOCAL_VENV_PYTHON"
elif command -v python3 >/dev/null 2>&1; then
  PYTHON="$(command -v python3)"
else
  echo "error: no usable Python found (neither $LOCAL_VENV_PYTHON nor python3 on PATH)." >&2
  echo "See scripts/setup_snowflake_trial.md to set up the venv for local use." >&2
  exit 1
fi

if [[ "$DROP_MODE" == true ]]; then
  echo "==> Dropping schema TRADE_PLATFORM.$TARGET_SCHEMA ..."
  "$PYTHON" "$RUN_SQL" --role CI_SERVICE --warehouse WH_CI \
    --sql "DROP SCHEMA IF EXISTS TRADE_PLATFORM.$TARGET_SCHEMA"
  echo "Dropped."
  exit 0
fi

echo "==> Cloning TRADE_PLATFORM.REFERENCE_SNAPSHOT -> TRADE_PLATFORM.$TARGET_SCHEMA ..."
START_TS=$(date +%s)
"$PYTHON" "$RUN_SQL" --role CI_SERVICE --warehouse WH_CI \
  --sql "CREATE OR REPLACE SCHEMA TRADE_PLATFORM.$TARGET_SCHEMA CLONE TRADE_PLATFORM.REFERENCE_SNAPSHOT"
END_TS=$(date +%s)
echo "Clone completed in $((END_TS - START_TS))s."
