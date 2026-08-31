{#
  (v3) Governance enforced, not just declared: fails the build if any
  model in core/, audit/, or marts/ lacks a non-null meta.owner. Pure
  metadata check via graph.nodes -- doesn't touch a warehouse table, but
  still needs to return a real query (dbt tests are pass/fail on row
  count), so violations become literal-value rows.
#}
{% set violations = [] %}
{% for node in graph.nodes.values() %}
  {% if node.resource_type == 'model' and node.fqn | length > 1 and node.fqn[1] in ['core', 'audit', 'marts'] %}
    {% if not node.meta or not node.meta.get('owner') %}
      {% do violations.append(node.name) %}
    {% endif %}
  {% endif %}
{% endfor %}

{% if violations | length > 0 %}
select model_name
from (
    values
    {% for v in violations %}
    ('{{ v }}'){{ "," if not loop.last }}
    {% endfor %}
) as t(model_name)
{% else %}
select 'none' as model_name where 1 = 0
{% endif %}
