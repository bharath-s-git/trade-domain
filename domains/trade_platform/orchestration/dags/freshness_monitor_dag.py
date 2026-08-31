"""Independent freshness watchdog (v2).

Scheduled every 15 minutes, deliberately decoupled from trade_pipeline_dag
so it still fires even if the main DAG is broken or was never scheduled.
Directly answers "how would you handle file arrival delays": in this case
study the generator is the source, so there's no independent upstream
file drop to wait on — but this is the general-purpose mechanism that
would flag a real upstream source going silent, exercised in the
acceptance test simply by not running the main DAG.

check_last_successful_batch and evaluate_freshness_sla are combined into
one task rather than the TIP's two (SnowflakeOperator then PythonOperator)
— splitting a single scalar query and its threshold comparison across two
Airflow tasks adds XCOM-passing overhead with no benefit for a check this
simple.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email

FRESHNESS_SLA_MINUTES = int(os.environ.get("FRESHNESS_SLA_MINUTES", "120"))
ALERT_EMAIL = os.environ.get("ALERT_EMAIL", "alerts@example.com")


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


def _check_freshness(**context) -> None:
    con = _get_snowflake_connection(role="TRANSFORMER", warehouse="WH_TRANSFORM")
    try:
        cur = con.cursor()
        try:
            cur.execute(
                "SELECT DATEDIFF('minute', MAX(load_ts), CURRENT_TIMESTAMP()) "
                "FROM RAW.TRADES_RAW"
            )
            row = cur.fetchone()
            minutes_since_last_batch = row[0] if row else None
        finally:
            cur.close()
    finally:
        con.close()

    if minutes_since_last_batch is None:
        raise RuntimeError("RAW.TRADES_RAW is empty — no batch has ever landed.")

    print(f"minutes_since_last_batch={minutes_since_last_batch}, SLA={FRESHNESS_SLA_MINUTES}")
    if minutes_since_last_batch > FRESHNESS_SLA_MINUTES:
        raise RuntimeError(
            f"Freshness SLA breached: {minutes_since_last_batch} minutes since the last "
            f"batch landed (SLA: {FRESHNESS_SLA_MINUTES} minutes)."
        )


def _alert_on_failure(context) -> None:
    ti = context["task_instance"]
    exc = context.get("exception")
    send_email(
        to=ALERT_EMAIL,
        subject="[freshness_monitor_dag] Freshness SLA breached",
        html_content=f"{ti.task_id} failed: {exc}<br>Log: {ti.log_url}",
    )


default_args = {
    "owner": "trade-platform-team",
    # A watchdog shouldn't retry-and-hide a genuine staleness finding —
    # data doesn't become fresh by retrying the check. One retry only to
    # absorb a transient connection blip, not to mask a real SLA breach.
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": _alert_on_failure,
}

with DAG(
    dag_id="freshness_monitor_dag",
    description="Independent freshness watchdog — fires even if trade_pipeline_dag is broken or unscheduled.",
    default_args=default_args,
    schedule_interval=timedelta(minutes=15),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["trade_platform", "monitoring"],
) as dag:

    evaluate_freshness_sla = PythonOperator(
        task_id="evaluate_freshness_sla",
        python_callable=_check_freshness,
    )
