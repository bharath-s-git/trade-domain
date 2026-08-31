{#
  Generic dbt test: fails (returns offending rows) if any business key has
  more than one ACTIVE row -- the invariant merge_versioned_entity is
  supposed to guarantee (exactly one current/active row per entity).
#}
{% test no_duplicate_active_version(model, business_key_column, status_column='status', active_value="'ACTIVE'") %}

select {{ business_key_column }}, count(*) as active_row_count
from {{ model }}
where {{ status_column }} = {{ active_value }}
group by {{ business_key_column }}
having count(*) > 1

{% endtest %}
