-- Rule 1: a RULE_LOWER_VERSION rejection must never share its
-- (trade_id, version) with the current row -- by definition, a
-- lower-version reject's version is strictly less than whatever's
-- current, so this should always hold under correct merge logic.
--
-- Scoped to RULE_LOWER_VERSION specifically (not every rejection_code):
-- CUSTOM_DUPLICATE_IN_BATCH and RULE_TIE_BREAK_LOSS legitimately DO share
-- their (trade_id, version) with the current winner -- that's the whole
-- point of a duplicate-of-a-legitimate-row or a tie-break loser, not a
-- data-integrity violation. An earlier, broader version of this test
-- checked every rejection_code and found 55 "violations" against live
-- data that were entirely CUSTOM_DUPLICATE_IN_BATCH/RULE_TIE_BREAK_LOSS
-- rows behaving exactly as designed.
select rt.trade_id, rt.version
from {{ ref('rejected_trades') }} rt
join {{ ref('trades_current') }} tc
  on tc.trade_id = rt.trade_id
 and tc.version = rt.version
where rt.rejection_code = 'RULE_LOWER_VERSION'
