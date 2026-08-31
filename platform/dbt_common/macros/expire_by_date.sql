{#
  Marks currently-active rows whose effective_date_column has passed as
  expired. Single UPDATE statement -- no classification/merge involved,
  this only ever transitions ACTIVE -> EXPIRED on rows already in the
  target relation.
#}
{% macro expire_by_date(target_relation, effective_date_column, status_column='status', active_value="'ACTIVE'", expired_value="'EXPIRED'") %}
{% if execute %}

{% set update_sql %}
    update {{ target_relation }}
    set {{ status_column }} = {{ expired_value }}
    where {{ status_column }} = {{ active_value }}
      and {{ effective_date_column }} < current_date()
{% endset %}

{% do run_query(update_sql) %}
{% endif %}
{% endmacro %}
