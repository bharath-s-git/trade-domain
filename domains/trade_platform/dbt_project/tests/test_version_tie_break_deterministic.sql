{#
  (v4) For every (trade_id, version) where a genuine tie occurred (visible
  via a RULE_TIE_BREAK_LOSS entry in rejected_trades, which only fires on a
  real conflict), reconstruct the full competing set (trades_current's
  winner + every losing row from rejected_trades) and confirm
  trades_current's actual winner matches what the SAME tie-break logic
  (trade_timestamp DESC, then source_system_priority ASC) independently
  computes as the expected winner -- not just that "some" row won.

  This is the single-run half of the (v4) acceptance criterion; the
  order-independence half (same result regardless of physical row order in
  the source file) is verified procedurally by running dbt build twice
  with --conflicting-version rows reversed and diffing trades_current, not
  by a single SQL query.
#}
with contested as (
    select distinct trade_id, version
    from {{ ref('rejected_trades') }}
    where rejection_code = 'RULE_TIE_BREAK_LOSS'
),

all_competitors as (
    select tc.trade_id, tc.version, tc.trade_timestamp, tc.source_system
    from {{ ref('trades_current') }} tc
    join contested c on c.trade_id = tc.trade_id and c.version = tc.version

    union all

    select rt.trade_id, rt.version, rt.trade_timestamp, rt.source_system
    from {{ ref('rejected_trades') }} rt
    join contested c on c.trade_id = rt.trade_id and c.version = rt.version
    where rt.rejection_code = 'RULE_TIE_BREAK_LOSS'
),

expected_winner as (
    select
        trade_id,
        version,
        trade_timestamp,
        source_system,
        row_number() over (
            partition by trade_id, version
            order by trade_timestamp desc, source_system_priority(source_system) asc
        ) as rn
    from all_competitors
)

select tc.trade_id, tc.version
from {{ ref('trades_current') }} tc
join contested c on c.trade_id = tc.trade_id and c.version = tc.version
join expected_winner ew
  on ew.trade_id = tc.trade_id and ew.version = tc.version and ew.rn = 1
where tc.trade_timestamp != ew.trade_timestamp
   or tc.source_system != ew.source_system
