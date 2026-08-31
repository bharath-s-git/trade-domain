#!/usr/bin/env bash
# (v4) Negative-test runner: proves merge_versioned_entity raises rather
# than silently picking a winner when tie_break_columns is omitted and a
# real same-version conflict exists (synthetic_conflict_no_tiebreak_test_model,
# built against tests/fixtures/synthetic_conflicting_entity.csv). This
# script's OWN exit code is the assertion: it exits 0 (pass) only if the
# dbt run FAILED, and exits 1 (fail) if the model built successfully,
# since that would mean the macro silently picked a winner instead of
# raising.
#
# Run from platform/dbt_common/:
#   tests/assert_raises_without_tiebreak.sh [--profiles-dir <path>]

set -uo pipefail  # deliberately not -e: a non-zero dbt exit is the expected, asserted outcome

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$SCRIPT_DIR"

DBT="${DBT_BIN:-.venv/bin/dbt}"

echo "==> Seeding synthetic_conflicting_entity..."
"$DBT" seed "$@" --select synthetic_conflicting_entity
seed_status=$?
if [[ $seed_status -ne 0 ]]; then
  echo "FAIL: seeding the conflict fixture itself failed (unrelated to the assertion) — cannot proceed." >&2
  exit 1
fi

echo "==> Running synthetic_conflict_no_tiebreak_test_model (expected to FAIL)..."
"$DBT" run "$@" --select synthetic_conflict_no_tiebreak_test_model
run_status=$?

if [[ $run_status -eq 0 ]]; then
  echo "FAIL: synthetic_conflict_no_tiebreak_test_model built successfully — merge_versioned_entity" >&2
  echo "      silently picked a winner instead of raising. This is the exact bug the (v4)" >&2
  echo "      tie-break correctness fix exists to prevent." >&2
  exit 1
fi

echo "PASS: merge_versioned_entity correctly raised (dbt run exit code: $run_status)."
exit 0
