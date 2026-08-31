-- depends_on: {{ ref('trades_current') }}
{#
  Standalone model, scheduled daily independent of ingestion (the Airflow
  DAG) -- not a post-hook on trades_current, since expiry needs to re-run
  even on days nothing new was ingested (a trade can age past its
  maturity_date with zero new activity). The depends_on comment above
  forces dbt DAG ordering (trades_current must exist/be current first)
  without needing ref('trades_current') to resolve to the real table --
  see trades_current.sql for why that ref would point at its runner view,
  not CORE.TRADES_CURRENT itself.
#}
{{ config(materialized='view', alias='trades_expiry_runner') }}

{%- set target_relation = api.Relation.create(
    database=this.database, schema=this.schema, identifier='trades_current'
) -%}

{%- do dbt_common.expire_by_date(
    target_relation=target_relation,
    effective_date_column='maturity_date',
    status_column='status',
    active_value="'ACTIVE'",
    expired_value="'EXPIRED'"
) -%}

select * from {{ target_relation }}
