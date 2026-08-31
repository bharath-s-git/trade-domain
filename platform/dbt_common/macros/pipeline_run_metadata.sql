{#
  on-run-end hook: writes one row per model to CONTROL.PIPELINE_RUN_LOG,
  using dbt's built-in `results` run-results context var. Table name is
  hardcoded (CONTROL.PIPELINE_RUN_LOG is a platform-wide operational table,
  not a per-domain concept) -- created here if missing, so this macro is
  self-contained.

  code_version is read from the GIT_SHA env var (set by CI); null
  locally, which is expected and fine.

  warehouse_name added via ALTER TABLE ... ADD COLUMN IF NOT EXISTS,
  not just the CREATE TABLE IF NOT EXISTS above -- an account that already
  ran this macro under an earlier shape has a live PIPELINE_RUN_LOG
  without this column, and CREATE ... IF NOT EXISTS is a no-op against an
  existing table, so the ALTER is what actually makes this
  migration-safe. current_warehouse() is what the backfill isolation check
  (reprocess_date.py) reads to prove a backfill run's models were logged
  against WH_CI, never WH_TRANSFORM -- a generically useful operational
  fact (which warehouse ran this model), not trade-domain-specific, so it
  stays in this domain-agnostic package rather than a trade-only table.
#}
{% macro pipeline_run_metadata() %}
{% if execute %}

{% do run_query("
    create table if not exists CONTROL.PIPELINE_RUN_LOG (
        pipeline_run_id   string,
        model_name        string,
        status            string,
        rows_affected     number,
        execution_time    float,
        code_version      string,
        warehouse_name    string,
        logged_at         timestamp_ltz default current_timestamp()
    )
") %}

{% do run_query("
    alter table CONTROL.PIPELINE_RUN_LOG add column if not exists warehouse_name string
") %}

{#- env_var() without a default is validated at PARSE time regardless of
    which branch references it, so it must be called with a default
    exactly once here, never bare -- calling it twice (once bare to check
    presence, once with a default for the value) still raises even though
    only the bare call's branch would ever be skipped at runtime. #}
{% set git_sha = env_var('GIT_SHA', '') %}

{% for result in results %}
{% set rows_affected = result.adapter_response.get('rows_affected') if result.adapter_response is mapping else none %}
{% set insert_sql %}
    insert into CONTROL.PIPELINE_RUN_LOG
        (pipeline_run_id, model_name, status, rows_affected, execution_time, code_version, warehouse_name)
    values (
        '{{ invocation_id }}',
        '{{ result.node.name }}',
        '{{ result.status }}',
        {{ rows_affected if rows_affected is not none else 'null' }},
        {{ result.execution_time }},
        {{ "'" ~ git_sha ~ "'" if git_sha else 'null' }},
        current_warehouse()
    )
{% endset %}
{% do run_query(insert_sql) %}
{% endfor %}

{% endif %}
{% endmacro %}
