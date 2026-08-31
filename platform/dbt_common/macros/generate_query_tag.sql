{#
  Returns a JSON string for a dbt_project.yml query-tag config or a
  pre-hook ALTER SESSION SET QUERY_TAG, so QUERY_HISTORY /
  WAREHOUSE_METERING_HISTORY can attribute cost by domain/environment/model.
#}
{% macro generate_query_tag(domain, environment) %}
{%- set model_name = model.name if model is defined else 'unknown' -%}
{{ return('{"domain": "' ~ domain ~ '", "environment": "' ~ environment ~ '", "model": "' ~ model_name ~ '"}') }}
{% endmacro %}
