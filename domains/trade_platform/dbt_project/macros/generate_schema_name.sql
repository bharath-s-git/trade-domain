{#
  Necessary plumbing for multi-schema model folders (staging -> STAGING,
  core -> CORE, audit -> AUDIT, marts -> MART). dbt's DEFAULT
  generate_schema_name APPENDS a model's +schema config to the profile's
  own target schema (<profile_schema>_<custom_schema>) rather than
  replacing it -- producing e.g. DBT_COMMON_TEST_DBT_COMMON_TEST instead
  of DBT_COMMON_TEST. Standard, widely used community override: replace
  instead of append whenever a custom schema is actually given.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
