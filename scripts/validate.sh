#!/usr/bin/env bash
# Quick, connection-light sanity gate -- `dbt deps` (resolve
# packages.yml, including dbt_common's local path dependency) then
# `dbt parse` (static DAG/Jinja validation). Deliberately not `dbt build`
# (that's scripts/test.sh's job, against a live cloned schema) -- this step
# runs first and fast, before a clone even exists.
#
# Runs INSIDE the pinned Docker image (the reusable CI workflow overrides
# its ENTRYPOINT to invoke this script directly; `dbt` is on PATH there).
# DBT_PROJECT_DIR is overridable so platform/ci_templates/reusable-dbt-ci.yml
# stays reusable across dbt projects beyond domains/trade_platform/dbt_project.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DBT_PROJECT_DIR="${DBT_PROJECT_DIR:-domains/trade_platform/dbt_project}"

# profiles/profiles.yml is gitignored and dockerignored (real credentials
# only ever live in env vars, never baked into the image or committed) --
# materialize it from the checked-in template if it doesn't already exist.
# Harmless no-op for a local dev who already has their own.
if [[ ! -f "$REPO_ROOT/profiles/profiles.yml" ]]; then
  cp "$REPO_ROOT/profiles/profiles.yml.template" "$REPO_ROOT/profiles/profiles.yml"
fi

cd "$DBT_PROJECT_DIR"
dbt deps
dbt parse
