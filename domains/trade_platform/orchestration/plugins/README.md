# plugins/

Deliberately empty. This directory exists for a conditional need ("custom
failure-alert callback, if needed beyond EmailOperator") that didn't
materialize — both DAGs' `on_failure_callback` functions call Airflow's
built-in `airflow.utils.email.send_email` directly, which is sufficient
for this project's alerting needs. No custom Airflow plugin is required.
