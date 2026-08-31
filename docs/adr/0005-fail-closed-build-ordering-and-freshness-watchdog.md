# 5. Fail-Closed Build Ordering and Freshness Watchdog

## Decision

Two related but independent decisions:

1. `trade_pipeline_dag`'s `dbt_build_core` task runs `dbt build` (which
   interleaves each model with its own attached tests, in DAG order) —
   never a separate `dbt run` followed by a later `dbt test` step.
   `dbt_build_marts` and `reconcile_batch_counts` are ordered strictly
   after `dbt_build_core`, so a failing test on `trades_current` stops the
   run before either executes.
2. `freshness_monitor_dag` is a second, **independent** DAG (own schedule,
   own failure path, no dependency on `trade_pipeline_dag`'s state) that
   checks `RAW.TRADES_RAW`'s most recent `load_ts` against a configurable
   SLA — so it still fires even if the main DAG is broken, paused, or was
   never scheduled at all.

## Context

An earlier version of this design (v1) ran `dbt_run` then `dbt_test` as
two separate, sequential steps. That ordering has a real hole: `dbt run`
materializes `trades_current` (and everything downstream of it)
*before* `dbt_test` ever gets a chance to catch a problem — a bad merge
is live in `CORE`/`MART`, visible to `REPORTER` and the Streamlit
dashboard, for the entire window between the two steps. "Fail-closed" was
an architectural claim the pipeline didn't actually keep.

Separately: this case study's own generator *is* the trade source, so
there's no realistic way to simulate an external upstream file simply
stopping — but a real trading system's upstream absolutely can go silent
(a vendor feed pauses, a partner's SFTP drop fails), and the case study's
rubric explicitly asks how that's handled. A watchdog *inside* the same
DAG that might be the thing that's broken doesn't answer that question —
if `trade_pipeline_dag` itself is what's down, a freshness check bolted
onto it never runs either.

## Options Considered

1. **`dbt run` then `dbt test` as separate steps** (v1, rejected). Simple,
   but structurally can't be fail-closed — by the time `dbt test` runs,
   the damage (if any) is already live downstream.
2. **`dbt build`, single DAG, no separate watchdog** (rejected as
   incomplete). Fixes the build-ordering hole, but still says nothing
   about the "pipeline didn't run at all" failure mode — a paused DAG, a
   crashed scheduler, or a silently-unscheduled DAG produces no alert
   under this option, since there's nothing left to detect it.
3. **`dbt build` for fail-closed ordering, plus an independent
   `freshness_monitor_dag`** (chosen). Two different failure modes need
   two different detection mechanisms: "the pipeline ran and produced bad
   data" (caught by `dbt build`'s interleaved tests) is not the same
   failure as "the pipeline didn't run at all" (caught only by something
   that doesn't depend on the pipeline having run). Conflating them into
   one mechanism leaves the second one uncovered.

## Evaluation Criteria

- A failing test on `trades_current` must make it structurally impossible
  for `trade_status_summary` to be built from the bad data in the same
  run — not just "usually caught eventually."
- The staleness check must not share a single point of failure with the
  thing it's watching — if `trade_pipeline_dag`'s scheduler entry, DAG
  file, or infrastructure is the actual problem, the watchdog still needs
  to fire.
- Both failure modes must be independently, deliberately reproducible for
  verification, not just "should work in theory" — see the acceptance
  tests below.

## Trade-offs

- `dbt build`'s interleaved test execution means a test failure on an
  *early* model (`stg_trades`) still blocks `dbt_build_core` from
  finishing, even though `trades_current`/`rejected_trades` might
  individually have been fine — accepted, since `stg_trades` failing
  usually means the input itself is suspect, and letting downstream
  models build on a source that already failed its own tests is exactly
  the risk this ADR exists to close off.
- `freshness_monitor_dag` running every 15 minutes independent of
  `trade_pipeline_dag` means redundant Snowflake queries even when
  everything is healthy — accepted as a small, fixed cost for a watchdog
  that has to be decoupled to do its job at all. The native alerting layer
  duplicates this same check as a native Snowflake `CREATE ALERT`, deliberately redundant with
  this Airflow-side watchdog for the same reason (if Airflow itself is
  down, only the Snowflake-native alert can still fire).

## Consequences

- Any future model added to the core build must be included in
  `dbt_build_core`'s `--select` list (or the project's model-selection
  convention) to get this fail-closed guarantee — a model built outside
  that step doesn't get it for free.
- `FRESHNESS_SLA_MINUTES` (env var, default 120 for this demo's cadence)
  is the single source of truth for "how stale is too stale." The native
  staleness alert reads the same variable name (`snowflake_setup/native_alerts.sql`,
  substituted by `scripts/run_sql.py`), so the two watchdogs stay in sync
  by construction rather than needing separate updates — set it once per
  environment.

## Rollback Strategy

Reverting `dbt_build_core` to a separate run/test split is a one-line
change to the `BashOperator`'s `bash_command` (no schema or macro change
involved) — not recommended, since it reintroduces the exact hole this
ADR closes, but mechanically trivial if ever needed for debugging.
Removing `freshness_monitor_dag` is deleting one file; nothing else
depends on it existing.
