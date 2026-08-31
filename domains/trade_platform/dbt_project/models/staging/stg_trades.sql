{{ config(materialized='view') }}

{#
  1:1 typed pass-through of STAGING.TRADES_STAGED, plus an
  is_intra_batch_duplicate flag. Deliberately not dropped here -- the
  duplicate itself becomes a rejected record downstream (trades_current's
  extra_rules), not a silent gap between what RAW/STAGING held and what
  reached CORE.

  reprocess_trade_date: optional dbt var, set only by
  backfill_dag.py's `dbt build --vars '{"reprocess_trade_date": "..."}'`.
  Filtering HERE (not inside merge_versioned_entity, which is explicitly
  not touched by this) keeps trades_current.sql's own source_relation=
  ref('stg_trades') call unchanged -- it just receives fewer rows when the
  var is set. stg_trades has exactly one downstream consumer
  (trades_current.sql), so this filter can't leak into an unrelated
  model's results. Unset (the live-pipeline default): no filter, every row
  passes through, identical to the pre-backfill-mechanism behavior.
#}
{% set reprocess_trade_date = var('reprocess_trade_date', none) %}

with staged as (
    select * from {{ source('trade_platform_native', 'trades_staged') }}
),

flagged as (
    select
        staged.*,
        row_number() over (
            partition by batch_id, trade_id, version
            order by load_ts, source_record_id
        ) as _dedup_rank
    from staged
)

select
    trade_id,
    version,
    trade_date,
    maturity_date,
    counterparty,
    instrument_type,
    notional,
    currency,
    price,
    source_system,
    trade_timestamp,
    batch_id,
    load_ts,
    source_record_id,
    (_dedup_rank > 1) as is_intra_batch_duplicate,
    -- Every trade newly reaching CORE starts ACTIVE; trades_expiry.sql's
    -- expire_by_date flips it to EXPIRED later, independent of ingestion.
    -- merge_versioned_entity's target table shape mirrors this source's
    -- shape, so trades_current needs this column here to have one at all.
    'ACTIVE' as status
from flagged
{% if reprocess_trade_date %}
where trade_date = '{{ reprocess_trade_date }}'
{% endif %}
