-- depends_on: {{ ref('trades_current') }}
{#
  Thin pass-through: AUDIT.REJECTED_TRADES is actually populated as a side
  effect of trades_current.sql's merge_versioned_entity call
  (rejected_log_relation), the same way trades_current.sql itself works.
  This node exists for DAG/documentation purposes and to give
  AUDIT.REJECTED_TRADES a queryable dbt-visible name.

  (v8) Columns are stg_trades's own flattened columns + rejection_code +
  rejected_at -- not a separate attempted_payload variant / rejection_reason
  pair as originally specified; see the TIP's v8 changelog entry.
#}
{{ config(materialized='view', alias='rejected_trades_runner') }}

{%- set rejected_relation = api.Relation.create(
    database=this.database, schema=this.schema, identifier='rejected_trades'
) -%}

select * from {{ rejected_relation }}
