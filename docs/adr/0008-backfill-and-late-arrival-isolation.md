# 8. Backfill and Late-Arrival Isolation

## Decision

`backfill_dag.py` handles both "rerun today's batch" and "reprocess a past
business date" through one mechanism: re-triggering the already-tested,
version-gated `merge_versioned_entity` for a `target_trade_date`
scope, isolated from live processing on three axes:

1. **Warehouse**: `dbt build --target backfill` runs on `WH_CI`, never
   `WH_TRANSFORM` — same rule the CI/clone tooling already follows (ADR 0004), extended
   here to backfill.
2. **Row scope**: `stg_trades.sql`'s `reprocess_trade_date` var (read by
   `trades_current.sql`'s unchanged `source_relation=ref('stg_trades')`
   call) filters the source to just `target_trade_date`'s rows — a
   backfill only touches what it's actually reprocessing.
3. **Concurrency**: `CONTROL.BACKFILL_LOCK`, one row per
   `target_trade_date`, acquired before the dbt build and released after
   (or on failure) — also what stops a same-day rerun from racing
   `trade_pipeline_dag`'s own live run for the same date, since both
   acquire the same lock row.

No new merge logic. `merge_versioned_entity` and its tie-break determinism
(ADR 0009) are untouched — this ADR is entirely about the isolation
*around* re-triggering already-correct logic.

## Context

Before this mechanism existed, "rerun today's batch" or "reprocess a
late-arriving file for a past date" had no actual procedure — just an
implicit claim that the pipeline's idempotency would make it safe. That
claim was true at the macro level (the version-gated merge, made
replay-order-safe by ADR 0009's tie-break fix) but said nothing about *how*
to safely re-trigger it
operationally: what stops a backfill from stealing production compute,
double-processing if triggered twice, or silently touching rows outside
its intended date scope.

## Options Considered

1. **No dedicated mechanism — just re-run `trade_pipeline_dag` manually
   with different generator output (rejected).** Reuses the live DAG's own
   warehouse (`WH_TRANSFORM`), meaning a backfill directly contends with
   today's live run — the exact problem ADR 0004 already solved for
   CI/clone workloads, reopened here for backfill specifically.
2. **A separate merge macro variant for backfill (rejected).** Would mean
   two code paths implementing "how a version conflict resolves," which
   could drift from each other — a backfill producing a *different*
   `trades_current` state than the original run would silently violate
   the very idempotency guarantee ADR 0009 was written to establish.
3. **One DAG, re-triggering the unchanged merge logic, isolated by
   warehouse + row scope + a concurrency lock (chosen).** The merge logic
   itself needs zero backfill-specific code; only the surrounding
   operational concerns (compute contention, scope, concurrency) are new.

## Evaluation Criteria

- A backfill and a live run must be able to execute *simultaneously*
  without either affecting the other's warehouse compute or the other's
  date's data.
- Two overlapping backfill/rerun attempts for the *same* date must be
  structurally prevented, not just discouraged by convention.
- The isolation claims (warehouse, scope) must be verifiable after the
  fact from Snowflake's own operational tables, not just asserted.

## Trade-offs

- `CONTROL.BACKFILL_LOCK`'s `PRIMARY KEY` constraint is informational only
  (Snowflake doesn't enforce uniqueness) — the real exclusivity comes from
  `reprocess_date.py`'s `INSERT ... WHERE NOT EXISTS` plus checking the
  affected row count, which has a narrow theoretical race window under
  truly simultaneous triggers. Accepted: this system's actual trigger path
  is a human manually running `airflow dags trigger`, not an automated
  high-concurrency caller, so the realistic risk is negligible relative to
  the complexity of building real mutual exclusion Snowflake doesn't
  natively offer.
- `stg_trades.sql` now carries a conditional filter it didn't originally
  need — a small addition to an existing model, made necessary because the
  isolation-by-scope requirement didn't exist when `stg_trades.sql` was
  first written. Kept minimal (one `{% if %}` block, default-off) rather
  than restructuring the model.
- `CONTROL.PIPELINE_RUN_LOG` and `CONTROL.RECONCILIATION_LOG` both needed
  additive schema changes (`warehouse_name`, `target_trade_date`) to make
  the isolation and reconciliation checks *provable* rather than assumed.
  Both are backward-compatible `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`
  additions, not breaking changes.

## Consequences

- Any future model added to `backfill_dag.py`'s `--select` list inherits
  the same `WH_CI` isolation automatically (it's a property of the
  `backfill` profile target, not something re-declared per model) — but
  must also respect `reprocess_trade_date` scoping if it reads from
  `stg_trades` (directly or transitively), the same way `trades_current`
  does, or it will silently process the full table instead of just the
  target date.
- `reprocess_date.py`'s `reconcile` action requires `--window-start`
  captured by the caller *before* triggering the dbt build — there is
  deliberately no "default to now" fallback, since that would silently
  make the WH_TRANSFORM-isolation check always pass regardless of whether
  isolation actually held (see the script's own docstring/comment).
- `CONTROL.BACKFILL_LOCK` rows must be cleaned up by `release_lock`
  (`trigger_rule=ALL_DONE`) on every path, including failure — a bug that
  ever bypasses this task leaves a permanent lock nothing else clears,
  blocking all future reprocessing of that date until manually deleted.

## Addendum (live concurrency testing) — trade_pipeline_dag didn't hold up its side

This ADR's Decision section already claimed the lock "prevents a same-day
rerun from overlapping `trade_pipeline_dag`'s own live run for the same
date, since both paths acquire the same lock row" — but `trade_pipeline_dag.py`
never actually acquired `CONTROL.BACKFILL_LOCK` at all until this was
caught during live concurrency testing. The mutual-exclusion
guarantee was one-sided: `backfill_dag.py` respected the lock, but nothing
stopped a live run from starting mid-backfill or vice versa. Fixed by
adding `acquire_lock`/`release_lock` tasks to `trade_pipeline_dag.py`
(same `reprocess_date.py` script, `CURRENT_DATE` as the target — a live
run always represents "today"), bookending the existing task chain the
same way `backfill_dag.py` already does. No change to the lock table's
own design or `backfill_dag.py`'s side — this was a one-sided gap, not a
flaw in the mechanism itself.

A second, deeper gap surfaced during the same round of testing: even
with the lock now correctly held by both DAGs, `trade_pipeline_dag`'s own
`dbt_build_core` was still reprocessing `stg_trades`' *entire* history
unscoped on every run — meaning it and a concurrent `backfill_dag` run
could still merge the *same* `trade_id`s into `CORE.TRADES_CURRENT`
simultaneously, racing each other regardless of the lock (the lock
prevents two runs *for the same date*, not row-level overlap between a
live run and a *different* date's backfill touching data the live run
was never supposed to touch in the first place). Fixed by scoping
`trade_pipeline_dag` to `reprocess_trade_date=<today>` too.
The lock and the row-scoping are two independent isolation mechanisms;
both need to be complete for the isolation guarantee to hold, not just one.

A third gap, unrelated to concurrency: re-running the fixed
same-date test still failed reconciliation, because `AUDIT.REJECTED_TRADES`'s
deliberate non-deduplication means every repeat pass over the same
date re-inserts a fresh rejection row for every still-losing entity,
permanently inflating that date's rejected count across repeat runs — the
entire point of `backfill_dag`'s same-day-rerun/re-triggered-backfill
support is repeat processing, so this wasn't a rare edge case. Fixed by
scoping `reprocess_date.py`'s reconciliation to count only rejections
logged during the current run (`rejected_at >= window_start`) rather than
all-time for the date.

A fourth, more fundamental gap, found only after testing against
a brand-new date proved the previous fix still didn't produce a clean result:
`backfill_dag.py`'s `dbt build --select` list never actually included
`stg_trades`. Since `stg_trades` is a `VIEW`, dbt leaves it exactly as
whichever *other* invocation last rebuilt it if it isn't itself selected
— meaning every backfill run had been reading a `stg_trades`
definition scoped to *someone else's* `reprocess_trade_date` (most often
the live pipeline's own `<today>`), not its own target date.
`dbt build` reported success while never running `stg_trades` at all, and
reconciliation showed zero winners and zero rejections against a real,
freshly-loaded date. This is very likely the actual explanation for most
of the confusing partial mismatches seen earlier while diagnosing the prior
two gaps — neither of which is invalidated by this; all three address real
issues of their own, this bug was just confounding the ability to verify
them cleanly. Fixed by adding `stg_trades` to the `--select` list, matching
what `trade_pipeline_dag.py`'s `dbt_build_core` already did correctly
from the start.

A fifth gap, found by the end-to-end regression suite
(`scripts/regression_test.sh`) once it existed to run this path without a
human manually staging each step: `backfill_dag.py` never triggered
`RAW.CONSUME_TRADES_TASK`. That task is created SUSPENDED (manual
`EXECUTE TASK` only, see `stream_task_consume.sql`), and `backfill_dag.py`
has no step that calls it — so a late-arriving file loaded specifically
for a backfill sits in `RAW.TRADES_RAW_STREAM`, never reaching
`STAGING.TRADES_STAGED`, and `dbt_build_backfill` classifies zero rows
against a nonzero `input_count`. Same "zero winners, zero rejections"
symptom as the fourth gap above, different root cause. Fixed by adding a
`consume_stream_task` step to `backfill_dag.py` (identical logic to
`trade_pipeline_dag.py`'s own task of the same name), between
`acquire_lock` and `dbt_build_backfill`.

## Rollback Strategy

Reverting to "no dedicated backfill mechanism" is deleting
`backfill_dag.py` and `reprocess_date.py` — `stg_trades.sql`'s
`reprocess_trade_date` var becomes permanently unset (a no-op, identical
to the pre-backfill-mechanism behavior) and can be left in place
harmlessly, or removed in the same revert. `CONTROL.BACKFILL_LOCK` can be
dropped independently (nothing else references it). The
`warehouse_name`/`target_trade_date` column additions to
`PIPELINE_RUN_LOG`/`RECONCILIATION_LOG` are additive and safe to leave even
if the rest of this mechanism is rolled back — no existing read path
breaks if these columns simply go unused.
