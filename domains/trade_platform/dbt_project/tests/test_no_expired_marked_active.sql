-- Rule 4: every trades_current row past its maturity_date must be EXPIRED,
-- not ACTIVE (whether trades_expiry.sql has run recently enough is a
-- freshness/scheduling concern for the watchdog alerting, not something
-- this test excuses).
-- Rule 3: no row should ever have reached trades_current already past
-- maturity relative to its own trade_date -- trades_current.sql's
-- extra_rules (maturity_date <= trade_date) should have rejected it
-- before it ever got this far.
select trade_id, version, 'STILL_ACTIVE_PAST_MATURITY' as violation
from {{ ref('trades_current') }}
where status = 'ACTIVE'
  and maturity_date < current_date()

union all

select trade_id, version, 'REACHED_CURRENT_ALREADY_MATURED' as violation
from {{ ref('trades_current') }}
where maturity_date <= trade_date
