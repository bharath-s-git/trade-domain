"""Daily expiry sweep — flips ACTIVE trades to EXPIRED once their
maturity_date has passed.

A standalone daily DAG, not a step inside trade_pipeline_dag, because
expiry has to run even on a day nothing new was ingested: a trade already
sitting in CORE.TRADES_CURRENT ages past its maturity_date purely by the
calendar moving forward, independent of any new file arriving. Tying this
to the ingestion DAG would silently skip expiry on any day with no new
batch.

Runs `dbt build --select trades_expiry trade_status_summary`:
trades_expiry.sql calls dbt_common's expire_by_date() macro (a direct
UPDATE ... SET status = 'EXPIRED' WHERE status = 'ACTIVE' AND
maturity_date < current_date()), and trade_status_summary is rebuilt
immediately after so the dashboard's status counts don't go stale until
the next unrelated live-pipeline run happens to rebuild it.

No CONTROL.BACKFILL_LOCK coordination needed: expire_by_date's UPDATE only
touches rows already ACTIVE with a past maturity_date, which is disjoint
from what a concurrent live run or backfill would be inserting (either of
those would have already rejected an already-matured incoming row via
merge_versioned_entity's own RULE_EFFECTIVE_DATE_PASSED guard, so it can
never hand this sweep an ACTIVE row that's also mid-write elsewhere).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.email import send_email

REPO_ROOT = Path(os.environ.get("REPO_ROOT", "/opt/repo"))
DBT_PROJECT_DIR = REPO_ROOT / "domains/trade_platform/dbt_project"
PROFILES_DIR = REPO_ROOT / "profiles"

ALERT_EMAIL = os.environ.get("ALERT_EMAIL", "alerts@example.com")


def _alert_on_failure(context) -> None:
    ti = context["task_instance"]
    send_email(
        to=ALERT_EMAIL,
        subject=f"[expire_sweep_dag] Task failed: {ti.task_id}",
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

with DAG(
    dag_id="expire_sweep_dag",
    description="Daily sweep: flips CORE.TRADES_CURRENT rows from ACTIVE to EXPIRED once past maturity_date.",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["trade_platform"],
) as dag:

    dbt_expire_sweep = BashOperator(
        task_id="dbt_expire_sweep",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt build --profiles-dir {PROFILES_DIR} --select trades_expiry trade_status_summary"
        ),
    )
