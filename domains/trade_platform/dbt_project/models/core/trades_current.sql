{#
  dbt's own materialization (view, aliased away from "trades_current")
  exists only so this file is a runnable dbt node with a DAG position --
  the REAL work happens via merge_versioned_entity's run_query side
  effects against CORE.TRADES_CURRENT directly (a plain table
  materialization here would conflict: dbt's own CREATE OR REPLACE would
  overwrite exactly what the macro just built). See dbt_common's
  synthetic_versioned_entity_test_model for the same pattern proved out
  generically first.
#}
{{ config(materialized='view', alias='trades_current_runner') }}

{%- set target_relation = api.Relation.create(
    database=this.database, schema=this.schema, identifier='trades_current'
) -%}
{%- set rejected_relation = api.Relation.create(
    database=this.database, schema='AUDIT', identifier='rejected_trades'
) -%}

{#- Must exist before merge_versioned_entity's tie_break_columns reference
    it below as plain SQL text. #}
{%- do dbt_common.source_system_priority() -%}

{%- do dbt_common.merge_versioned_entity(
    target_relation=target_relation,
    source_relation=ref('stg_trades'),
    business_key_column='trade_id',
    version_column='version',
    effective_date_column='maturity_date',
    rejected_log_relation=rejected_relation,
    extra_rules=[
      {'condition': 'notional <= 0', 'rule_code': "'CUSTOM_INVALID_NOTIONAL'"},
      {'condition': 'currency not in (select code from ' ~ ref('ref_currency_codes') ~ ')', 'rule_code': "'CUSTOM_INVALID_CURRENCY'"},
      {'condition': 'counterparty is null', 'rule_code': "'CUSTOM_MISSING_COUNTERPARTY'"},
      {'condition': 'maturity_date <= trade_date', 'rule_code': "'CUSTOM_INVALID_MATURITY'"},
      {'condition': 'is_intra_batch_duplicate', 'rule_code': "'CUSTOM_DUPLICATE_IN_BATCH'"}
    ],
    tie_break_columns=[
      {'column': 'trade_timestamp', 'direction': 'desc'},
      {'column': 'source_system_priority(source_system)', 'direction': 'asc'}
    ]
) -%}

select * from {{ target_relation }}
