{#
  Negative test: proves merge_versioned_entity raises rather than
  silently picking a winner when tie_break_columns is omitted and a real
  same-version conflict exists in the source data. This proof belongs in
  dbt_common's own test suite, independent of any consuming domain.

  This model is EXPECTED TO FAIL. Tagged negative_test and excluded from
  every normal build/test command in this repo (dbt_common/README.md,
  the CI config) — never run it via a bare `dbt build`/`dbt run`/
  `dbt test`. Invoke it only via
  tests/assert_raises_without_tiebreak.sh, which asserts the run's exit
  code is non-zero (i.e. that it correctly raised) and would itself fail
  if this model ever built successfully.
#}
{{ config(materialized='view', tags=['negative_test']) }}

{%- set target_relation = api.Relation.create(
    database=target.database, schema=target.schema, identifier='synthetic_conflict_no_tiebreak_target'
) -%}

{#- tie_break_columns deliberately omitted below. #}
{%- do merge_versioned_entity(
    target_relation=target_relation,
    source_relation=ref('synthetic_conflicting_entity'),
    business_key_column='entity_key',
    version_column='entity_version',
    effective_date_column='valid_until'
) -%}

select * from {{ target_relation }}
