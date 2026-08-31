"""Backfill / same-day rerun DAG.

acquire_lock -> consume_stream_task -> dbt_build_backfill ->
reconcile_and_check_isolation -> release_lock

Manually triggered with a required `target_trade_date` param (Airflow's
"Trigger DAG w/ config" UI, or `airflow dags trigger backfill_dag --conf
'{"target_trade_date": "2026-08-20"}'`) -- handles both trigger modes:
target_trade_date = today (same-day rerun after a mid-day fix) or a past
date (historical backfill / late-arriving file, within the data
contract's late_arrival_window_days).

consume_stream_task: RAW.CONSUME_TRADES_TASK is created SUSPENDED (manual
EXECUTE TASK only, see stream_task_consume.sql) -- a late-arriving file
loaded via load_to_snowflake.py for a backfill sits in
RAW.TRADES_RAW_STREAM until something consumes it into
STAGING.TRADES_STAGED. Without this step, dbt_build_backfill's stg_trades
selection sees none of that file's rows yet, and reconciliation reports
accepted=0/rejected=0 against a nonzero input_count -- the same "zero
winners, zero rejections" signature as an unscoped stg_trades selector,
but a different root cause. Identical logic to trade_pipeline_dag.py's own
consume_stream_task (kept duplicated rather than factored into a shared
module, consistent with every DAG file in this repo being self-contained).

Isolation from live processing: dbt_build_backfill runs `--target backfill`
(WH_CI, never WH_TRANSFORM -- ADR 0004/0008) and
`--vars '{"reprocess_trade_date": "<date>"}'`, which stg_trades.sql
uses to scope the merge to just that date's rows -- see
docs/adr/0008-backfill-and-late-arrival-isolation.md. No new merge logic:
merge_versioned_entity itself is untouched.

release_lock runs with trigger_rule=ALL_DONE (always, even on failure) --
a crashed run must not leave CONTROL.BACKFILL_LOCK holding a stale row that
blocks every future run for that date forever.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email
from airflow.utils.trigger_rule import TriggerRule

REPO_ROOT = Path(os.environ.get("REPO_ROOT", "/opt/repo"))
DBT_PROJECT_DIR = REPO_ROOT / "domains/trade_platform/dbt_project"
PROFILES_DIR = REPO_ROOT / "profiles"
REPROCESS_SCRIPT = REPO_ROOT / "domains/trade_platform/orchestration/dags/scripts/reprocess_date.py"

ALERT_EMAIL = os.environ.get("ALERT_EMAIL", "alerts@example.com")


def _alert_on_failure(context) -> None:
    ti = context["task_instance"]
    send_email(
        to=ALERT_EMAIL,
        subject=f"[backfill_dag] Task failed: {ti.task_id}",
        html_content=(
            f"Task <b>{ti.task_id}</b> in run {context['run_id']} failed.<br>"
            f"Log: {ti.log_url}"
        ),
    )


default_args = {
    "owner": "trade-platform-team",
    "retries": 0,  # a backfill is an explicit, deliberate re-trigger -- retrying it automatically risks masking the actual failure reason
    "on_failure_callback": _alert_on_failure,
}


def _run(cmd: list, cwd: Path | None = None) -> str:
    # See trade_pipeline_dag.py's identical helper for why check_returncode()
    # is called after printing, not passed as subprocess.run(check=True).
    result = subprocess.run(cmd, cwd=str(cwd) if cwd else None, capture_output=True, text=True)
    print(result.stdout)
    if result.stderr:
        print(result.stderr, file=sys.stderr)
    result.check_returncode()
    return result.stdout


def _target_trade_date(context) -> str:
    target_trade_date = context["params"].get("target_trade_date")
    if not target_trade_date:
        raise ValueError(
            "target_trade_date is required -- trigger this DAG with "
            "--conf '{\"target_trade_date\": \"<ISO date>\"}'"
        )
    return target_trade_date


def _acquire_lock(**context) -> None:
    target_trade_date = _target_trade_date(context)
    run_id = context["run_id"]
    _run(
        [
            sys.executable,
            str(REPROCESS_SCRIPT),
            "acquire",
            "--target-trade-date",
            target_trade_date,
            "--run-id",
            run_id,
        ]
    )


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
            # Nothing new since the last consume -- not necessarily an error
            # here (unlike the live pipeline): a same-day rerun with no new
            # file to reprocess still has a legitimate reason to run.
            return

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


def _dbt_build_backfill(**context) -> None:
    target_trade_date = _target_trade_date(context)
    window_start = datetime.now(timezone.utc).isoformat()
    context["ti"].xcom_push(key="window_start", value=window_start)

    _run(
        [
            "dbt",
            "build",
            "--profiles-dir",
            str(PROFILES_DIR),
            "--target",
            "backfill",
            "--select",
            # stg_trades MUST be selected explicitly, not left to dbt's own
            # ref()-following -- it's a VIEW, and dbt only recreates a
            # selected node. Omitting it here means this view's WHERE
            # trade_date=<...> clause -- baked in by whichever OTHER dbt
            # invocation (e.g. the live pipeline's own
            # reprocess_trade_date=today) most recently rebuilt it -- is
            # never updated to this run's own target_trade_date, so
            # trades_current reads a stale, wrong-date-filtered view and
            # classifies nothing.
            "stg_trades",
            "trades_current",
            "rejected_trades",
            "trade_status_summary",
            "--vars",
            f'{{"reprocess_trade_date": "{target_trade_date}"}}',
        ],
        cwd=DBT_PROJECT_DIR,
    )


def _reconcile_and_check_isolation(**context) -> None:
    target_trade_date = _target_trade_date(context)
    run_id = context["run_id"]
    window_start = context["ti"].xcom_pull(task_ids="dbt_build_backfill", key="window_start")

    _run(
        [
            sys.executable,
            str(REPROCESS_SCRIPT),
            "reconcile",
            "--target-trade-date",
            target_trade_date,
            "--run-id",
            run_id,
            "--window-start",
            window_start,
        ]
    )


def _release_lock(**context) -> None:
    target_trade_date = _target_trade_date(context)
    run_id = context["run_id"]
    _run(
        [
            sys.executable,
            str(REPROCESS_SCRIPT),
            "release",
            "--target-trade-date",
            target_trade_date,
            "--run-id",
            run_id,
        ]
    )


with DAG(
    dag_id="backfill_dag",
    description="Same-day rerun / historical backfill, isolated on WH_CI. Manually triggered with target_trade_date.",
    default_args=default_args,
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "target_trade_date": Param(
            default=None,
            type=["string", "null"],
            description="ISO date (e.g. 2026-08-20) to reprocess -- today for a same-day rerun, a past date for a historical backfill.",
        ),
    },
    tags=["trade_platform", "backfill"],
) as dag:

    acquire_lock = PythonOperator(
        task_id="acquire_lock",
        python_callable=_acquire_lock,
    )

    consume_stream_task = PythonOperator(
        task_id="consume_stream_task",
        python_callable=_consume_stream_task,
    )

    dbt_build_backfill = PythonOperator(
        task_id="dbt_build_backfill",
        python_callable=_dbt_build_backfill,
    )

    reconcile_and_check_isolation = PythonOperator(
        task_id="reconcile_and_check_isolation",
        python_callable=_reconcile_and_check_isolation,
    )

    release_lock = PythonOperator(
        task_id="release_lock",
        python_callable=_release_lock,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    acquire_lock >> consume_stream_task >> dbt_build_backfill >> reconcile_and_check_isolation >> release_lock
