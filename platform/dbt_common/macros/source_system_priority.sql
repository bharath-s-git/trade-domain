{#
  Creates/replaces a real Snowflake SQL function
  source_system_priority(source_system_value STRING) RETURNS NUMBER,
  mapping each source system to its priority rank (0 = highest) from the
  `source_system_priority` dbt var -- the consuming project's mirror of
  data_contract.yml's source_system_priority list. Lower rank wins
  the final tie-break step in merge_versioned_entity when trade_timestamp
  is also identical.

  A real function, not a Jinja macro return value, so it can appear as
  plain SQL text inside a tie_break_columns entry (e.g.
  "source_system_priority(source_system)") without needing Jinja
  rendering at that call site -- merge_versioned_entity's tie_break_columns
  are spliced into a MERGE's ORDER BY as-is (dbt_common/macros/
  merge_versioned_entity.sql), which only works for a genuine SQL
  expression, not a nested macro invocation.

  Call {% do dbt_common.source_system_priority() %} once, before any model
  in the same run references the function -- e.g. at the top of
  trades_current.sql, immediately before its merge_versioned_entity call.

  Unlisted source systems get a large fallback rank (sort last / lowest
  priority) rather than erroring -- an unrecognized source system is a
  data-quality signal to catch downstream (e.g. a schema/contract test),
  not a reason to fail this specific tie-break.
#}
{% macro source_system_priority() %}
{% if execute %}

{%- set priority_list = var('source_system_priority', []) -%}

{% set create_sql %}
create or replace function source_system_priority(source_system_value string)
returns number
as
$$
  case source_system_value
    {%- for s in priority_list %}
    when '{{ s }}' then {{ loop.index0 }}
    {%- endfor %}
    else 9999
  end
$$
{% endset %}

{% do run_query(create_sql) %}
{% endif %}
{% endmacro %}
