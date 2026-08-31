#!/usr/bin/env bash
# Quick, connection-light sanity gate -- `dbt deps` (resolve
# packages.yml, including dbt_common's local path dependency) then
# `dbt parse` (static DAG/Jinja validation). Deliberately not `dbt build`
# (that's scripts/test.sh's job, against a live cloned schema) -- this step
# runs first and fast, before a clone even exists.
#
# Runs INSIDE the pinned Docker image (the reusable CI workflow overrides
# its ENTRYPOINT to invoke this script directly; `dbt` is on PATH there).
# TRADE_DBT_PROJECT_DIR is overridable so platform/ci_templates/reusable-dbt-ci.yml
# stays reusable across dbt projects beyond domains/trade_platform/dbt_project.
# Deliberately NOT named DBT_PROJECT_DIR: dbt-core's own CLI auto-reads that
# exact name as an env-var equivalent of --project-dir (Click's
# auto_envvar_prefix="DBT" convention). If it were exported under that name,
# dbt would resolve it a second time, relative to the new cwd this script's
# own `cd` already moved into, and fail with "Path '...' does not exist" --
# a real risk specifically when this script is invoked through something
# that exports every variable it's given (e.g. `docker run -e
# TRADE_DBT_PROJECT_DIR`), not when it's just a plain, unexported shell
# variable.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TRADE_DBT_PROJECT_DIR="${TRADE_DBT_PROJECT_DIR:-domains/trade_platform/dbt_project}"

# profiles/profiles.yml is gitignored and dockerignored (real credentials
# only ever live in env vars, never baked into the image or committed) --
# materialize it from the checked-in template if it doesn't already exist.
# Harmless no-op for a local dev who already has their own.
if [[ ! -f "$REPO_ROOT/profiles/profiles.yml" ]]; then
  cp "$REPO_ROOT/profiles/profiles.yml.template" "$REPO_ROOT/profiles/profiles.yml"
fi

cd "$TRADE_DBT_PROJECT_DIR"
dbt deps
dbt parse
