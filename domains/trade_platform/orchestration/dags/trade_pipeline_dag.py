"""Main trade pipeline DAG.

acquire_lock -> generate_trades -> load_to_snowflake -> consume_stream_task ->
dbt_build_core -> reconcile_batch_counts -> dbt_build_marts -> release_lock

Fail-closed by design: dbt_build_core runs `dbt build` (not `dbt run` then
`dbt test` as two separate steps) — dbt build interleaves each model with
its own attached tests in DAG order, so a failing test on trades_current
stops the run before reconcile_batch_counts or dbt_build_marts ever
executes. See docs/adr/0005-fail-closed-build-ordering-and-freshness-watchdog.md.

consume_stream_task is a PythonOperator, not a declarative Airflow
SnowflakeOperator: EXECUTE TASK is asynchronous -- a bare SnowflakeOperator
running EXECUTE TASK returns before the task actually finishes, so this
needs a poll-until-done loop a declarative operator can't express.
Connects via the same SNOWFLAKE_* env vars every other script in this repo
uses (snowflake.connector directly), rather than introducing a second,
parallel Airflow-Connections-based auth mechanism alongside it.

acquire_lock/release_lock: this DAG's own live run for TODAY's date
must hold CONTROL.BACKFILL_LOCK too, or backfill_dag.py's same-day-rerun
guard is one-sided — a live run could otherwise freely start mid-backfill
and vice versa. Uses reprocess_date.py's acquire/release actions (the same
script backfill_dag.py uses), scoped to CURRENT_DATE at DAG-run time, not
a per-batch date -- a live run always represents "today." See
docs/adr/0008-backfill-and-late-arrival-isolation.md's addendum.

Expiry (dbt build --select trades_expiry) is deliberately NOT a step in
this DAG -- see expire_sweep_dag.py, a separate daily DAG, so expiry isn't
skipped on days with no new file to ingest.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email
from airflow.utils.trigger_rule import TriggerRule

REPO_ROOT = Path(os.environ.get("REPO_ROOT", "/opt/repo"))
GEN_DIR = REPO_ROOT / "domains/trade_platform/data_generator"
DBT_PROJECT_DIR = REPO_ROOT / "domains/trade_platform/dbt_project"
PROFILES_DIR = REPO_ROOT / "profiles"
RECONCILE_SCRIPT = REPO_ROOT / "domains/trade_platform/orchestration/dags/scripts/reconcile_batch_counts.py"
REPROCESS_SCRIPT = REPO_ROOT / "domains/trade_platform/orchestration/dags/scripts/reprocess_date.py"

ALERT_EMAIL = os.environ.get("ALERT_EMAIL", "alerts@example.com")


def _alert_on_failure(context) -> None:
    ti = context["task_instance"]
    send_email(
        to=ALERT_EMAIL,
        subject=f"[trade_pipeline_dag] Task failed: {ti.task_id}",
        html_content=(
            f"Task <b>{ti.task_id}</b> in run {context['run_id']} failed after all retries.<br>"
            f"Log: {ti.log_url}"
        ),
    )


default_args = {
    "owner": "trade-platform-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": _alert_on_failure,
}


def _run(cmd: list, cwd: Path | None = None) -> str:
    # subprocess.run(check=True) raises before a caller ever sees stdout/stderr
    # on failure -- print them here, inside the try, so the actual underlying
    # error (e.g. a Snowflake connection error) lands in the task log instead
    # of just "returned non-zero exit status 1".
    result = subprocess.run(cmd, cwd=str(cwd) if cwd else None, capture_output=True, text=True)
    print(result.stdout)
    if result.stderr:
        print(result.stderr, file=sys.stderr)
    result.check_returncode()
    return result.stdout


def _acquire_lock(**context) -> None:
    run_id = context["run_id"]
    _run(
        [
            sys.executable,
            str(REPROCESS_SCRIPT),
            "acquire",
            "--target-trade-date",
            date.today().isoformat(),
            "--run-id",
            run_id,
            "--role",
            "TRANSFORMER",
            "--warehouse",
            "WH_TRANSFORM",
        ]
    )


def _release_lock(**context) -> None:
    run_id = context["run_id"]
    _run(
        [
            sys.executable,
            str(REPROCESS_SCRIPT),
            "release",
            "--target-trade-date",
            date.today().isoformat(),
            "--run-id",
            run_id,
            "--role",
            "TRANSFORMER",
            "--warehouse",
            "WH_TRANSFORM",
        ]
    )


def _generate_trades(**context) -> None:
    stdout = _run([sys.executable, "generate_trades.py", "--count", "500"], cwd=GEN_DIR)

    manifest_path = None
    for line in stdout.splitlines():
        if line.startswith("Manifest -> "):
            manifest_path = line.split("Manifest -> ", 1)[1].strip()
    if not manifest_path:
        raise RuntimeError("could not find 'Manifest -> <path>' in generate_trades.py output")

    with open(manifest_path) as f:
        manifest = json.load(f)

    batch_id = manifest["batch_id"]
    ti = context["ti"]
    ti.xcom_push(key="batch_id", value=batch_id)
    ti.xcom_push(key="batch_file", value=str(GEN_DIR / "output" / f"{batch_id}.jsonl"))


def _load_to_snowflake(**context) -> None:
    batch_file = context["ti"].xcom_pull(task_ids="generate_trades", key="batch_file")
    _run([sys.executable, "load_to_snowflake.py", "--file", batch_file], cwd=GEN_DIR)


def _get_snowflake_connection(role: str, warehouse: str):
    import snowflake.connector

    org = os.environ["SNOWFLAKE_ORGANIZATION_NAME"]
    account_name = os.environ["SNOWFLAKE_ACCOUNT_NAME"]
    user = os.environ["SNOWFLAKE_USER"]

    kwargs = dict(
        account=f"{org}-{account_name}",
        user=user,
        role=role,
        warehouse=warehouse,
        database="TRADE_PLATFORM",
    )

    private_key_pem = os.environ.get("SNOWFLAKE_PRIVATE_KEY")
    if private_key_pem:
        from cryptography.hazmat.primitives import serialization

        key = serialization.load_pem_private_key(private_key_pem.encode(), password=None)
        kwargs["private_key"] = key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    else:
        kwargs["password"] = os.environ["SNOWFLAKE_PASSWORD"]

    return snowflake.connector.connect(**kwargs)


def _consume_stream_task(**context) -> None:
    con = _get_snowflake_connection(role="TRANSFORMER", warehouse="WH_INGEST")
    try:
        cur = con.cursor()
        try:
            cur.execute("SELECT SYSTEM$STREAM_HAS_DATA('RAW.TRADES_RAW_STREAM')")
            has_data = cur.fetchone()[0]
        finally:
            cur.close()
        if not has_data:
            raise RuntimeError("RAW.TRADES_RAW_STREAM reports no data after load_to_snowflake — nothing to consume.")

        cur = con.cursor()
        try:
            cur.execute(
                "SELECT COALESCE(MAX(SCHEDULED_TIME), '1970-01-01'::TIMESTAMP_LTZ) "
                "FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'CONSUME_TRADES_TASK'))"
            )
            baseline = cur.fetchone()[0]
        finally:
            cur.close()

        cur = con.cursor()
        try:
            cur.execute("EXECUTE TASK RAW.CONSUME_TRADES_TASK")
        finally:
            cur.close()

        # EXECUTE TASK is asynchronous -- poll TASK_HISTORY for a run
        # scheduled after our baseline, not just "the most recent row"
        # (which could be stale from an earlier trigger).
        deadline = time.time() + 90
        while time.time() < deadline:
            cur = con.cursor()
            try:
                cur.execute(
                    "SELECT STATE, ERROR_CODE, ERROR_MESSAGE "
                    "FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'CONSUME_TRADES_TASK')) "
                    "WHERE SCHEDULED_TIME > %s ORDER BY SCHEDULED_TIME DESC LIMIT 1",
                    (baseline,),
                )
                row = cur.fetchone()
            finally:
                cur.close()
            if row and row[0] in ("SUCCEEDED", "FAILED", "SKIPPED", "CANCELLED"):
                state, error_code, error_message = row
                if state != "SUCCEEDED":
                    raise RuntimeError(f"CONSUME_TRADES_TASK ended in state={state} error_code={error_code}: {error_message}")
                return
            time.sleep(2)
        raise RuntimeError("CONSUME_TRADES_TASK did not complete within 90s")
    finally:
        con.close()


def _dbt_build_core(**context) -> None:
    # reprocess_trade_date=today, not unscoped: stg_trades.sql's
    # reprocess_trade_date var (added for backfill_dag.py's isolation) also
    # closes a genuine concurrency race here. Without it, this task
    # reprocesses the ENTIRE stg_trades history on every run -- harmless
    # when only one dbt invocation ever runs at a time, but a real bug once
    # a second, genuinely concurrent dbt invocation exists
    # (backfill_dag's dbt_build_backfill): both would merge the SAME
    # historical trade_ids into CORE.TRADES_CURRENT simultaneously, racing
    # each other's MERGE against the other's reject-log read regardless of
    # merge_versioned_entity's own internal statement ordering. Scoping
    # this run to today's date makes the two DAGs' row-sets disjoint by
    # construction -- late-arriving/historical data is backfill_dag's job
    # exclusively (see docs/adr/0008-backfill-and-late-arrival-isolation.md),
    # not something the live pipeline should ever reprocess.
    window_start = datetime.now(timezone.utc).isoformat()
    context["ti"].xcom_push(key="window_start", value=window_start)

    _run(
        [
            "dbt",
            "deps",
            "--profiles-dir",
            str(PROFILES_DIR),
        ],
        cwd=DBT_PROJECT_DIR,
    )
    _run(
        [
            "dbt",
            "build",
            "--profiles-dir",
            str(PROFILES_DIR),
            "--select",
            "stg_trades",
            "trades_current",
            "rejected_trades",
            "--exclude",
            "tag:negative_test",
            "--vars",
            f'{{"reprocess_trade_date": "{date.today().isoformat()}"}}',
        ],
        cwd=DBT_PROJECT_DIR,
    )


def _reconcile_batch_counts(**context) -> None:
    batch_id = context["ti"].xcom_pull(task_ids="generate_trades", key="batch_id")
    window_start = context["ti"].xcom_pull(task_ids="dbt_build_core", key="window_start")
    _run([sys.executable, str(RECONCILE_SCRIPT), "--batch-id", batch_id, "--window-start", window_start])


with DAG(
    dag_id="trade_pipeline_dag",
    description="Generate -> load -> consume -> dbt build (core) -> reconcile -> dbt build (marts). Fail-closed.",
    default_args=default_args,
    schedule_interval=None,  # manually triggered for this demo cadence — see docs/setup_and_execution_guide.md
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["trade_platform"],
) as dag:

    acquire_lock = PythonOperator(
        task_id="acquire_lock",
        python_callable=_acquire_lock,
    )

    generate_trades = PythonOperator(
        task_id="generate_trades",
        python_callable=_generate_trades,
    )

    load_to_snowflake = PythonOperator(
        task_id="load_to_snowflake",
        python_callable=_load_to_snowflake,
    )

    consume_stream_task = PythonOperator(
        task_id="consume_stream_task",
        python_callable=_consume_stream_task,
    )

    dbt_build_core = PythonOperator(
        task_id="dbt_build_core",
        python_callable=_dbt_build_core,
    )

    reconcile_batch_counts = PythonOperator(
        task_id="reconcile_batch_counts",
        python_callable=_reconcile_batch_counts,
    )

    dbt_build_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt build --profiles-dir {PROFILES_DIR} --select trade_status_summary"
        ),
    )

    release_lock = PythonOperator(
        task_id="release_lock",
        python_callable=_release_lock,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    (
        acquire_lock
        >> generate_trades
        >> load_to_snowflake
        >> consume_stream_task
        >> dbt_build_core
        >> reconcile_batch_counts
        >> dbt_build_marts
        >> release_lock
    )
