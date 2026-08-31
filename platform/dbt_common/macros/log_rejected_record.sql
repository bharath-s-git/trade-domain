{#
  Standalone reject-logger for models that do their own classification
  (e.g. rejected_trades.sql re-deriving rejection codes independently
  of trades_current.sql) rather than going through merge_versioned_entity
  (which does the equivalent insert internally, since it already has the
  classified row set in hand and re-deriving it via a second ref() would
  just duplicate the same computation).

  source_relation must already carry rejection_reason_column and
  rejection_code_column as real columns (named however the caller likes;
  they pass through unchanged as part of source_relation's own column
  list) -- only rows where rejection_code_column is not null are inserted,
  as [source_relation's own columns, reason/code included] + rejected_at.
  rejection_reason_column isn't referenced separately in the SQL below; it
  exists so callers can name it explicitly rather than the macro assuming
  a convention, but its actual inclusion comes from being one of
  source_relation's columns.
#}
{% macro log_rejected_record(rejected_log_relation, source_relation, rejection_reason_column, rejection_code_column) %}
{% if execute %}

{%- set source_columns = adapter.get_columns_in_relation(source_relation) | map(attribute='name') | list -%}
{%- set cols = source_columns | join(', ') -%}

{% set insert_sql %}
    insert into {{ rejected_log_relation }} ({{ cols }}, rejected_at)
    select {{ cols }}, current_timestamp()
    from {{ source_relation }}
    where {{ rejection_code_column }} is not null
{% endset %}

{% do run_query(insert_sql) %}
{% endif %}
{% endmacro %}
