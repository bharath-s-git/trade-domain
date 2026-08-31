{#
  Genericity proof: exercises merge_versioned_entity and expire_by_date
  against the synthetic fixture (entity_key/entity_version/valid_until —
  deliberately not trade_id/version/maturity_date) to prove the macros are
  domain-agnostic before any trade-specific model depends on them.

  merge_versioned_entity is side-effecting (it runs the actual MERGE/INSERT
  via run_query internally, since it needs to write to two separate target
  tables in one call — not something dbt's own incremental materialization
  supports for a single model). This model's own compiled SQL is just a
  passthrough read of the resulting target table; the real work already
  happened by the time that SELECT runs.
#}
{{ config(materialized='view') }}

{%- set target_relation = api.Relation.create(
    database=target.database, schema=target.schema, identifier='synthetic_versioned_entity_target'
) -%}
{%- set rejected_relation = api.Relation.create(
    database=target.database, schema=target.schema, identifier='synthetic_versioned_entity_rejected'
) -%}

{%- do merge_versioned_entity(
    target_relation=target_relation,
    source_relation=ref('synthetic_versioned_entity'),
    business_key_column='entity_key',
    version_column='entity_version',
    effective_date_column='valid_until',
    status_column='status',
    active_status_value="'ACTIVE'",
    rejected_log_relation=rejected_relation,
    tie_break_columns=[{'column': 'updated_at', 'direction': 'DESC'}]
) -%}

{#- Simulate an entity that was valid when inserted but has since expired,
    to exercise expire_by_date independently of the merge's own
    effective-date pre-screen (which only catches a row that's ALREADY
    expired at insert time -- a different case from an existing active row
    aging out over time). #}
{%- do run_query(
    "insert into " ~ target_relation ~
    " (entity_key, entity_version, valid_until, status, updated_at, description) " ~
    "select 'E7', 1, '2020-01-01'::date, 'ACTIVE', current_timestamp(), " ~
    "'seventh entity - inserted active, should be expired by expire_by_date'"
) -%}

{%- do expire_by_date(
    target_relation=target_relation,
    effective_date_column='valid_until',
    status_column='status',
    active_value="'ACTIVE'",
    expired_value="'EXPIRED'"
) -%}

select * from {{ target_relation }}
