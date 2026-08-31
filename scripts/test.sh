#!/usr/bin/env bash
# `dbt build` -- fail-closed, interleaved model+test execution (ADR
# 0005), never a separate `dbt run` then `dbt test`. TARGET defaults to
# `ci` (see profiles/profiles.yml.template's `ci` output, pinned to
# CI_SERVICE/WH_CI) but is overridable so a developer can run this exact
# script locally against `dev` and get identical `dbt build` behavior to
# what CI runs inside the same pinned image -- just against their own
# schema/warehouse instead of an ephemeral CI clone.
#
# --exclude tag:negative_test: platform/dbt_common's
# synthetic_conflict_no_tiebreak_test_model is deliberately expected to
# fail (it proves merge_versioned_entity raises without tie_break_columns)
# -- excluded from every normal build/test invocation per
# platform/dbt_common/README.md, and asserted separately by
# platform/dbt_common/tests/assert_raises_without_tiebreak.sh as its own
# CI step (see reusable-dbt-ci.yml), not by this script.
#
# Runs INSIDE the pinned Docker image, same as validate.sh.
# See validate.sh's own comment for why this is TRADE_DBT_PROJECT_DIR, not
# the more obvious DBT_PROJECT_DIR -- dbt-core reserves that exact name.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TRADE_DBT_PROJECT_DIR="${TRADE_DBT_PROJECT_DIR:-domains/trade_platform/dbt_project}"
TARGET="${TARGET:-ci}"

# See validate.sh's comment -- same profiles.yml materialization.
if [[ ! -f "$REPO_ROOT/profiles/profiles.yml" ]]; then
  cp "$REPO_ROOT/profiles/profiles.yml.template" "$REPO_ROOT/profiles/profiles.yml"
fi

cd "$TRADE_DBT_PROJECT_DIR"
dbt build --target "$TARGET" --exclude tag:negative_test
