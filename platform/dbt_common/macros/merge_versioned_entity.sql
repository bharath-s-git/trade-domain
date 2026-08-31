{#
  Generic, domain-agnostic versioned-entity merge.

  Classifies every source row against the current target (LEFT JOIN on
  business_key_column) into INSERT / REPLACE / rejected, applying (in
  order): extra_rules -> built-in effective-date check
  (effective_date_column already in the past -> reject; this is a "don't
  insert an already-expired entity" guard, distinct from expire_by_date's
  job of expiring an EXISTING active row over time) -> lower-version check.

  Two rows can compete for the SAME final state: two
  source rows sharing (business_key_column, version_column) in one batch,
  or a source row whose version equals the CURRENT target's version. Both
  are resolved by ONE ranking per business_key_column, ordered by
  version_column DESC then tie_break_columns (tie_break_columns only ever
  matters when the version itself ties) -- so "beats other rows in this
  batch" and "beats what's already in the target" are the same
  computation, not two special cases. If tie_break_columns=[] and such a
  conflict genuinely exists, this raises rather than silently picking
  whichever row the warehouse happened to order first.

  Surviving winners are applied via a single MERGE. Every other (source)
  row is rejected with a specific rule code and, if rejected_log_relation
  is given, inserted there as [all source columns] + rejection_code +
  rejected_at.

  extra_rules[].condition and extra_rules[].rule_code are both spliced in
  as raw SQL, not auto-quoted -- callers pass rule_code as an
  already-quoted literal (e.g. "'CUSTOM_INVALID_NOTIONAL'"), matching how
  condition is already treated as a raw expression rather than special-cased.
#}
{% macro merge_versioned_entity(
    target_relation,
    source_relation,
    business_key_column,
    version_column,
    effective_date_column,
    status_column='status',
    active_status_value="'ACTIVE'",
    rejected_log_relation=none,
    extra_rules=[],
    tie_break_columns=[]
) %}

{#- The whole body below is side-effecting (schema introspection + DDL/DML
    via run_query) and must never run outside real execution (dbt run/
    test/seed/build) -- dbt's own convention is that `dbt compile` and the
    initial parse phase every command starts with are side-effect-free.
    Without this guard, even a bare `dbt compile` would have silently
    mutated warehouse state, and the conflict-check branch below broke
    dbt's parse phase entirely by trying to inspect a run_query() result
    before any connection exists. #}
{% if execute %}

{%- set source_columns = adapter.get_columns_in_relation(source_relation) | map(attribute='name') | list -%}
{%- set cols = source_columns | join(', ') -%}

{#- Ensure the target exists (empty is fine) before referencing it below --
    an empty target's LEFT JOIN naturally classifies every source row as
    INSERT, so there's no need to special-case "first ever run". #}
{% do run_query(
    "create table if not exists " ~ target_relation ~ " like " ~ source_relation
) %}

{% if rejected_log_relation %}
{#- Same idea as the target: auto-create if missing, so callers don't need
    a separate DDL step. LIKE won't work here (it only copies source_relation's
    own columns) since this table needs two extra columns -- CTAS with an
    always-false WHERE creates an empty table with the right shape instead. #}
{% do run_query(
    "create table if not exists " ~ rejected_log_relation ~ " as select " ~ cols ~
    ", cast(null as string) as rejection_code, current_timestamp() as rejected_at from " ~
    source_relation ~ " where 1 = 0"
) %}
{% endif %}

{% set classified_cte %}
with source_rows as (
    select * from {{ source_relation }}
),

target_rows as (
    select * from {{ target_relation }}
),

pre_screened as (
    select
        s.*,
        coalesce(
            {%- for rule in extra_rules %}
            case when {{ rule.condition }} then {{ rule.rule_code }} end,
            {%- endfor %}
            case when s.{{ effective_date_column }} < current_date() then 'RULE_EFFECTIVE_DATE_PASSED' end,
            cast(null as string)
        ) as _pre_rejection_code
    from source_rows s
),

candidates as (
    select {{ cols }}, _pre_rejection_code, false as _is_target_row
    from pre_screened
    where _pre_rejection_code is null

    union all

    select {{ cols }}, cast(null as string) as _pre_rejection_code, true as _is_target_row
    from target_rows t
    where exists (
        select 1 from pre_screened p
        where p._pre_rejection_code is null
          and p.{{ business_key_column }} = t.{{ business_key_column }}
    )
),

ranked as (
    select
        c.*,
        row_number() over (
            partition by c.{{ business_key_column }}
            order by
                c.{{ version_column }} desc
                {#- tb.column is used unqualified (no "c." prefix): candidates
                    is the only table in scope here, so a bare column name
                    resolves unambiguously, and this lets tb.column also be a
                    function-call expression (e.g. a domain's own
                    source_system_priority(source_system)) rather than only
                    ever a plain column name. #}
                {%- for tb in tie_break_columns %}, {{ tb.column }} {{ tb.direction }}{% endfor %}
        ) as _rank,
        max(c.{{ version_column }}) over (
            partition by c.{{ business_key_column }}
        ) as _max_version,
        count(*) over (
            partition by c.{{ business_key_column }}, c.{{ version_column }}
        ) as _version_group_size
    from candidates c
)

select
    {{ cols }},
    _is_target_row,
    (_rank = 1 and _is_target_row = false) as _is_winner,
    case
        when _rank = 1 and _is_target_row = false then null
        when {{ version_column }} < _max_version then 'RULE_LOWER_VERSION'
        else 'RULE_TIE_BREAK_LOSS'
    end as _rejection_code
from ranked
{% endset %}

{#- Rejected rows never reach here (pre_screened filters them before the
    ranking CTE even sees them) -- they're rejected via _pre_rejection_code,
    computed once more below for the reject-log insert, since it's cheaper
    to recompute than to carry it through every downstream CTE. #}
{% set pre_rejected_cte %}
select
    {{ cols }},
    coalesce(
        {%- for rule in extra_rules %}
        case when {{ rule.condition }} then {{ rule.rule_code }} end,
        {%- endfor %}
        case when {{ effective_date_column }} < current_date() then 'RULE_EFFECTIVE_DATE_PASSED' end,
        cast(null as string)
    ) as _rejection_code
from {{ source_relation }}
{% endset %}

{% if not tie_break_columns %}
    {% set conflict_check_sql %}
        select count(*) as conflict_count
        from ({{ classified_cte }}) t
        where t._is_target_row = false
          and t._is_winner = false
          and t._rejection_code = 'RULE_TIE_BREAK_LOSS'
    {% endset %}
    {% set conflict_results = run_query(conflict_check_sql) %}
    {% set conflict_count = conflict_results.columns[0].values()[0] %}
    {% if conflict_count > 0 %}
        {{ exceptions.raise_compiler_error(
            "merge_versioned_entity: " ~ conflict_count ~ " row(s) share (" ~ business_key_column ~ ", " ~ version_column ~
            ") with another source row or the current target, and no tie_break_columns were provided. " ~
            "Provide tie_break_columns to resolve deterministically instead of picking a nondeterministic winner."
        ) }}
    {% endif %}
{% endif %}

{#- The reject-log INSERT must run BEFORE the MERGE, not after.
    classified_cte's target_rows sub-query is a live
    `select * from target_relation` -- if it's evaluated AFTER merge_sql has
    already applied this run's winners, a brand-new business key (no prior
    competitor) now sees its own just-merged row as a SECOND candidate
    competing against its own source row. Depending on which of the two
    identical-looking rows an otherwise-harmless tie-break assigns rank 1
    to, the genuine winning source row can be spuriously logged to
    rejected_log_relation as RULE_TIE_BREAK_LOSS in the very same run that
    correctly accepted it, producing a CONTROL.RECONCILIATION_LOG mismatch
    (input < accepted + rejected). Running both statements against the SAME
    pre-merge target state (this ordering) eliminates the race entirely;
    classified_cte's own definition is unchanged. #}
{% if rejected_log_relation %}
    {% set reject_insert_sql %}
        insert into {{ rejected_log_relation }} ({{ cols }}, rejection_code, rejected_at)
        select {{ cols }}, _rejection_code, current_timestamp()
        from ({{ pre_rejected_cte }})
        where _rejection_code is not null

        union all

        select {{ cols }}, _rejection_code, current_timestamp()
        from ({{ classified_cte }})
        where _is_target_row = false and _is_winner = false and _rejection_code is not null
    {% endset %}
    {% do run_query(reject_insert_sql) %}
{% endif %}

{% set merge_sql %}
    merge into {{ target_relation }} as tgt
    using (
        select {{ cols }} from ({{ classified_cte }})
        where _is_winner
    ) as src
    on tgt.{{ business_key_column }} = src.{{ business_key_column }}
    when matched then update set
        {%- for col in source_columns %}
        tgt.{{ col }} = src.{{ col }}{{ "," if not loop.last }}
        {%- endfor %}
    when not matched then insert ({{ cols }})
    values (
        {%- for col in source_columns %}
        src.{{ col }}{{ "," if not loop.last }}
        {%- endfor %}
    )
{% endset %}
{% do run_query(merge_sql) %}

{% endif %}
{% endmacro %}
