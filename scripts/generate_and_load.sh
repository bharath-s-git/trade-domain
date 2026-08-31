#!/usr/bin/env bash
# Convenience wrapper: generate a trade batch and load it into RAW.
#
# Not a substitute for the Airflow DAG
# (generate -> load -> transform -> test, fail-closed) — this is a manual/
# dev-loop convenience for exercising generation + load by hand.
#
# Usage:
#   scripts/generate_and_load.sh [--count N] [--bootstrap] [-- <extra generate_trades.py args>]
#
# Requires SNOWFLAKE_ORGANIZATION_NAME / SNOWFLAKE_ACCOUNT_NAME / SNOWFLAKE_USER
# / SNOWFLAKE_PASSWORD (or SNOWFLAKE_PRIVATE_KEY) already exported — see
# scripts/setup_snowflake_trial.md — and domains/trade_platform/data_generator/.venv
# already created (python3 -m venv .venv && .venv/bin/pip install -r requirements.txt).

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
GEN_DIR="$REPO_ROOT/domains/trade_platform/data_generator"

COUNT=500
BOOTSTRAP=false
EXTRA_GEN_ARGS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --count)
      COUNT="$2"
      shift 2
      ;;
    --bootstrap)
      BOOTSTRAP=true
      shift
      ;;
    --)
      shift
      EXTRA_GEN_ARGS+=("$@")
      break
      ;;
    *)
      EXTRA_GEN_ARGS+=("$1")
      shift
      ;;
  esac
done

for var in SNOWFLAKE_ORGANIZATION_NAME SNOWFLAKE_ACCOUNT_NAME SNOWFLAKE_USER; do
  if [[ -z "${!var:-}" ]]; then
    echo "error: $var is not set. See scripts/setup_snowflake_trial.md." >&2
    exit 1
  fi
done
if [[ -z "${SNOWFLAKE_PASSWORD:-}" && -z "${SNOWFLAKE_PRIVATE_KEY:-}" ]]; then
  echo "error: set either SNOWFLAKE_PASSWORD or SNOWFLAKE_PRIVATE_KEY." >&2
  exit 1
fi

if [[ ! -x "$GEN_DIR/.venv/bin/python" ]]; then
  echo "error: $GEN_DIR/.venv not found. Run:" >&2
  echo "  cd $GEN_DIR && python3 -m venv .venv && .venv/bin/pip install -r requirements.txt" >&2
  exit 1
fi

cd "$GEN_DIR"

echo "==> Generating batch (--count $COUNT)..."
GEN_CMD=(.venv/bin/python generate_trades.py --count "$COUNT")
if [[ ${#EXTRA_GEN_ARGS[@]} -gt 0 ]]; then
  GEN_CMD+=("${EXTRA_GEN_ARGS[@]}")
fi
"${GEN_CMD[@]}"

BATCH_FILE="$(ls -t output/*.jsonl | head -1)"
echo "==> Loading $BATCH_FILE into RAW.TRADES_RAW..."

LOAD_ARGS=(--file "$BATCH_FILE")
if [[ "$BOOTSTRAP" == true ]]; then
  LOAD_ARGS+=(--bootstrap)
fi

.venv/bin/python load_to_snowflake.py "${LOAD_ARGS[@]}"
