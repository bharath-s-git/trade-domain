#!/usr/bin/env python3
"""Live-credential regression suite for the trade platform.

Orchestrates the same scripts the Airflow DAGs call (generate_trades.py,
load_to_snowflake.py, run_sql.py, dbt build, reconcile_batch_counts.py,
reprocess_date.py) end to end against a real Snowflake account, and asserts
the specific invariants this platform's live testing found real bugs in.
No new pipeline logic here -- this only orchestrates and asserts.

Requires the same SNOWFLAKE_* env vars (and optionally ALERT_EMAIL) every
other script in this repo uses. Run against a dev/trial account, not a
schema anyone else depends on concurrently -- checks 1 and 3 generate real
batches and briefly hold CONTROL.BACKFILL_LOCK for today's date, the same
way trade_pipeline_dag/backfill_dag do.

Usage:
  scripts/regression_test.py
  scripts/regression_test.py --skip lock-blocking   # comma-separated check names to skip
"""

from __future__ import annotations

import argparse
import ast
import json
import subprocess
import sys
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
GEN_DIR = REPO_ROOT / "domains/trade_platform/data_generator"
DBT_PROJECT_DIR = REPO_ROOT / "domains/trade_platform/dbt_project"
PROFILES_DIR = REPO_ROOT / "profiles"
RUN_SQL = REPO_ROOT / "scripts/run_sql.py"
RECONCILE_SCRIPT = REPO_ROOT / "domains/trade_platform/orchestration/dags/scripts/reconcile_batch_counts.py"
REPROCESS_SCRIPT = REPO_ROOT / "domains/trade_platform/orchestration/dags/scripts/reprocess_date.py"

LOCAL_VENV_PYTHON = GEN_DIR / ".venv/bin/python"
PYTHON = str(LOCAL_VENV_PYTHON) if LOCAL_VENV_PYTHON.exists() else sys.executable

RESULTS: list[tuple[str, bool, str]] = []


def record(name: str, passed: bool, detail: str = "") -> None:
    status = "PASS" if passed else "FAIL"
    print(f"[{status}] {name}" + (f" -- {detail}" if detail else ""))
    RESULTS.append((name, passed, detail))


def run(cmd: list[str], cwd: Path | None = None, check: bool = True) -> subprocess.CompletedProcess:
    result = subprocess.run(cmd, cwd=str(cwd) if cwd else None, capture_output=True, text=True)
    print(result.stdout)
    if result.stderr:
        print(result.stderr, file=sys.stderr)
    if check:
        result.check_returncode()
    return result


def run_sql_rows(sql: str, role: str = "TRANSFORMER", warehouse: str = "WH_TRANSFORM") -> list[tuple]:
    """Runs a SELECT via run_sql.py and parses its printed row output back into tuples."""
    result = run([PYTHON, str(RUN_SQL), "--role", role, "--warehouse", warehouse, "--sql", sql])
    rows = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if line.startswith("(") and line.endswith(")"):
            try:
                rows.append(ast.literal_eval(line))
            except (ValueError, SyntaxError):
                continue
    return rows


def generate_and_load(count: int, late_for_date: str | None = None) -> tuple[str, str]:
    cmd = [PYTHON, "generate_trades.py", "--count", str(count)]
    if late_for_date:
        cmd += ["--late-for-date", late_for_date]
    result = run(cmd, cwd=GEN_DIR)

    manifest_path = None
    for line in result.stdout.splitlines():
        if line.startswith("Manifest -> "):
            manifest_path = line.split("Manifest -> ", 1)[1].strip()
    if not manifest_path:
        raise RuntimeError("could not find 'Manifest -> <path>' in generate_trades.py output")

    with open(manifest_path) as f:
        manifest = json.load(f)
    batch_id = manifest["batch_id"]
    batch_file = str(GEN_DIR / "output" / f"{batch_id}.jsonl")

    run([PYTHON, "load_to_snowflake.py", "--file", batch_file], cwd=GEN_DIR)
    return batch_id, batch_file


def consume_stream_task() -> None:
    run([PYTHON, str(RUN_SQL), "--role", "TRANSFORMER", "--warehouse", "WH_INGEST", "--sql", "EXECUTE TASK RAW.CONSUME_TRADES_TASK"])
    deadline = time.time() + 90
    while time.time() < deadline:
        rows = run_sql_rows(
            "SELECT STATE FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'CONSUME_TRADES_TASK')) "
            "ORDER BY SCHEDULED_TIME DESC LIMIT 1",
            role="TRANSFORMER",
            warehouse="WH_INGEST",
        )
        if rows and rows[0][0] in ("SUCCEEDED", "FAILED", "SKIPPED", "CANCELLED"):
            if rows[0][0] != "SUCCEEDED":
                raise RuntimeError(f"CONSUME_TRADES_TASK ended in state={rows[0][0]}")
            return
        time.sleep(2)
    raise RuntimeError("CONSUME_TRADES_TASK did not complete within 90s")


def dbt_build(target: str, select: list[str], reprocess_trade_date: str) -> None:
    run(
        [
            "dbt",
            "build",
            "--profiles-dir",
            str(PROFILES_DIR),
            "--target",
            target,
            "--select",
            *select,
            "--exclude",
            "tag:negative_test",
            "--vars",
            f'{{"reprocess_trade_date": "{reprocess_trade_date}"}}',
        ],
        cwd=DBT_PROJECT_DIR,
    )


# ----------------------------------------------------------------------
# Check 1 + 2: fresh batch through the full pipeline, reconciliation
# balances, no duplicate active trade_id.
# ----------------------------------------------------------------------
def check_fresh_batch_reconciles() -> str | None:
    today = date.today().isoformat()
    batch_id, _ = generate_and_load(count=200)
    consume_stream_task()

    window_start = datetime.now(timezone.utc).isoformat()
    dbt_build("dev", ["stg_trades", "trades_current", "rejected_trades"], today)
    run(["dbt", "build", "--profiles-dir", str(PROFILES_DIR), "--target", "dev", "--select", "trade_status_summary"], cwd=DBT_PROJECT_DIR)

    result = run([PYTHON, str(RECONCILE_SCRIPT), "--batch-id", batch_id, "--window-start", window_start], check=False)
    mismatch = "mismatch=True" in result.stdout
    record("fresh batch reconciliation balances", result.returncode == 0 and not mismatch, result.stdout.strip().splitlines()[-1] if result.stdout.strip() else "")
    return batch_id


def check_no_duplicate_active_trade_id() -> None:
    rows = run_sql_rows(
        "SELECT COUNT(*) FROM (SELECT trade_id FROM CORE.TRADES_CURRENT GROUP BY trade_id HAVING COUNT(*) > 1)"
    )
    dup_count = rows[0][0] if rows else None
    record("no duplicate active trade_id in CORE.TRADES_CURRENT", dup_count == 0, f"duplicate trade_ids found: {dup_count}")


# ----------------------------------------------------------------------
# Check 3: same-day backfill lock blocking.
# ----------------------------------------------------------------------
def check_lock_blocking() -> None:
    today = date.today().isoformat()
    live_run_id = f"regression-live-{uuid.uuid4().hex[:8]}"
    backfill_run_id = f"regression-backfill-{uuid.uuid4().hex[:8]}"

    acquired_live = run(
        [PYTHON, str(REPROCESS_SCRIPT), "acquire", "--target-trade-date", today, "--run-id", live_run_id],
        check=False,
    )
    if acquired_live.returncode != 0:
        record(
            "same-day backfill lock blocking",
            False,
            f"could not acquire the lock for today ({today}) to set up this check -- "
            "another process may already hold it; re-run when no pipeline is mid-run",
        )
        return

    try:
        blocked = run(
            [PYTHON, str(REPROCESS_SCRIPT), "acquire", "--target-trade-date", today, "--run-id", backfill_run_id],
            check=False,
        )
        record("same-day backfill lock blocking", blocked.returncode != 0, "second acquire for the same date should fail while the first holds the lock")
    finally:
        run([PYTHON, str(REPROCESS_SCRIPT), "release", "--target-trade-date", today, "--run-id", live_run_id], check=False)
        run([PYTHON, str(REPROCESS_SCRIPT), "release", "--target-trade-date", today, "--run-id", backfill_run_id], check=False)


LATE_ARRIVAL_WINDOW_DAYS = 5  # matches domains/trade_platform/data_contract.yml


def _find_unused_historical_date() -> str | None:
    """Picks a date within the late-arrival window with zero existing
    RAW.TRADES_RAW rows, so this check doesn't collide with data left over
    from a previous manual test or a previous run of this same script --
    a real, recurring hazard on a long-lived dev/trial account, not a
    hypothetical one (this test run itself once tripped over exactly this,
    reusing a date another test had already loaded into earlier the same
    day, which reconciled as a false mismatch).
    """
    for offset in range(1, LATE_ARRIVAL_WINDOW_DAYS + 1):
        candidate = (date.today() - timedelta(days=offset)).isoformat()
        rows = run_sql_rows(f"SELECT COUNT(*) FROM RAW.TRADES_RAW WHERE raw_payload:trade_date::date = '{candidate}'")
        if rows and rows[0][0] == 0:
            return candidate
    return None


# ----------------------------------------------------------------------
# Check 4: historical-date backfill reconciles.
# ----------------------------------------------------------------------
def check_backfill_reconciles() -> None:
    target_date = _find_unused_historical_date()
    if target_date is None:
        record(
            "historical backfill reconciliation balances",
            False,
            f"every date in the last {LATE_ARRIVAL_WINDOW_DAYS} days already has RAW.TRADES_RAW rows -- "
            "can't isolate a clean date for this check on this account right now",
        )
        return
    run_id = f"regression-backfill-{uuid.uuid4().hex[:8]}"

    generate_and_load(count=100, late_for_date=target_date)
    consume_stream_task()

    acquired = run(
        [PYTHON, str(REPROCESS_SCRIPT), "acquire", "--target-trade-date", target_date, "--run-id", run_id],
        check=False,
    )
    if acquired.returncode != 0:
        record("historical backfill reconciliation balances", False, f"could not acquire CONTROL.BACKFILL_LOCK for {target_date}")
        return

    try:
        window_start = datetime.now(timezone.utc).isoformat()
        dbt_build("backfill", ["stg_trades", "trades_current", "rejected_trades", "trade_status_summary"], target_date)

        result = run(
            [PYTHON, str(REPROCESS_SCRIPT), "reconcile", "--target-trade-date", target_date, "--run-id", run_id, "--window-start", window_start],
            check=False,
        )
        mismatch = "mismatch=True" in result.stdout
        record("historical backfill reconciliation balances", result.returncode == 0 and not mismatch, result.stdout.strip().splitlines()[-1] if result.stdout.strip() else "")
    finally:
        run([PYTHON, str(REPROCESS_SCRIPT), "release", "--target-trade-date", target_date, "--run-id", run_id], check=False)


# ----------------------------------------------------------------------
# Check 5: REPORTER sees masked notional/counterparty.
# ----------------------------------------------------------------------
# notional (NUMBER) masks to NULL; counterparty (STRING) masks to the
# literal '***MASKED***' -- see snowflake_setup/masking_policies.sql's two
# policy definitions, which return different sentinels per type.
MASKED_STRING = "***MASKED***"


def check_reporter_masking(core_batch_id: str | None) -> None:
    if core_batch_id:
        core_rows = run_sql_rows(
            f"SELECT notional, counterparty FROM CORE.TRADES_CURRENT WHERE batch_id = '{core_batch_id}' LIMIT 1",
            role="REPORTER",
            warehouse="WH_REPORT",
        )
    else:
        core_rows = run_sql_rows(
            "SELECT notional, counterparty FROM CORE.TRADES_CURRENT LIMIT 1", role="REPORTER", warehouse="WH_REPORT"
        )
    core_masked = bool(core_rows) and core_rows[0][0] is None and core_rows[0][1] == MASKED_STRING
    record("REPORTER sees masked CORE.TRADES_CURRENT.notional/counterparty", core_masked, f"row returned: {core_rows[0] if core_rows else 'no rows'}")

    rejected_rows = run_sql_rows(
        "SELECT notional, counterparty FROM AUDIT.REJECTED_TRADES LIMIT 1", role="REPORTER", warehouse="WH_REPORT"
    )
    if rejected_rows:
        rejected_masked = rejected_rows[0][0] is None and rejected_rows[0][1] == MASKED_STRING
        record("REPORTER sees masked AUDIT.REJECTED_TRADES.notional/counterparty", rejected_masked, f"row returned: {rejected_rows[0]}")
    else:
        record("REPORTER sees masked AUDIT.REJECTED_TRADES.notional/counterparty", True, "no rejected rows exist yet, nothing to check")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--skip",
        default="",
        help="Comma-separated check names to skip: fresh-batch, duplicate-trade-id, lock-blocking, backfill, masking.",
    )
    args = parser.parse_args()
    skip = {s.strip() for s in args.skip.split(",") if s.strip()}

    batch_id = None
    if "fresh-batch" not in skip:
        batch_id = check_fresh_batch_reconciles()
    if "duplicate-trade-id" not in skip:
        check_no_duplicate_active_trade_id()
    if "lock-blocking" not in skip:
        check_lock_blocking()
    if "backfill" not in skip:
        check_backfill_reconciles()
    if "masking" not in skip:
        check_reporter_masking(batch_id)

    print()
    print("=" * 50)
    passed = sum(1 for _, ok, _ in RESULTS if ok)
    failed = [name for name, ok, _ in RESULTS if not ok]
    print(f"Regression summary: {passed} passed, {len(failed)} failed")
    if failed:
        print("Failed checks:")
        for name in failed:
            print(f"  - {name}")
        sys.exit(1)
    print("All checks passed.")


if __name__ == "__main__":
    main()
