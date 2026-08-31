-- depends_on: {{ ref('trades_expiry') }}
{{ config(materialized='table') }}

{#
  Plain aggregation, no side-effecting macros needed -- unlike
  trades_current/trades_expiry/rejected_trades, this model only reads.
  SUM(notional) is computed here, inside the TRANSFORMER-owned dbt run,
  BEFORE masking_policies.sql's row-level masking applies to
  CORE.TRADES_CURRENT.notional -- so the aggregate stays meaningful to
  REPORTER even though the underlying row-level values it queries are
  masked for that role (snowflake_setup/masking_policies.sql).

  The depends_on comment above forces dbt DAG ordering: without it,
  trade_status_summary and trades_expiry are siblings (both only ref()
  trades_current), so dbt's thread scheduler can run them in either order
  -- observed running trade_status_summary BEFORE trades_expiry's status
  flip had committed, aggregating stale ACTIVE/EXPIRED counts. This forces
  trades_expiry to commit first on every build that selects both, matching
  trades_expiry.sql's own use of the same trick to order itself after
  trades_current.
#}
select
    status,
    instrument_type,
    currency,
    date_trunc('day', trade_date) as trade_day,
    count(*) as trade_count,
    sum(notional) as total_notional
from {{ ref('trades_current') }}
group by status, instrument_type, currency, date_trunc('day', trade_date)
