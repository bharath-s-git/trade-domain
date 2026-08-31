# 9. Version Tie-Break Determinism

## Decision

When two source rows for the same `trade_id` carry the same `version` (or
an incoming row's version equals the current `trades_current` row's
version), `trades_current.sql` resolves the conflict deterministically:
`trade_timestamp` descending (most recent source-side event wins), then —
only if `trade_timestamp` also ties — `source_system` priority ascending,
via `data_contract.yml`'s `source_system_priority` list (looked up through
`source_system_priority()`, a real Snowflake function `platform/dbt_common`
creates from the `source_system_priority` dbt var). This is supplied as
`merge_versioned_entity`'s `tie_break_columns` parameter (a generic
extension point) — never omitted for this domain.

## Context

`version` is only a safe total order if a single authoritative sequencer
assigns it. This system accepts submissions that could, in principle, come
from more than one upstream path, so "replace with same version" (rule 2)
was originally undefined: whichever record happened to process last would
silently win — and, critically, that outcome could differ depending on
execution/replay order. That undermines every idempotency and
replay-safety claim made throughout the ingestion, merge, and backfill
paths, since none of them hold if reprocessing the same rows in a
different physical order can produce a different final state.

## Options Considered

1. **No tie-break; last-processed-wins by accident** (rejected — the
   original, undiscovered bug). Whatever order Snowflake happened to
   process rows in decided the outcome. Not reproducible, not testable,
   not defensible if a real trade's current state depended on it.
2. **`trade_timestamp` alone** (rejected as insufficient, not wrong).
   Correct for the overwhelming majority of real conflicts — two systems
   rarely emit the exact same event timestamp — but not provably
   deterministic on its own: two rows can share `trade_timestamp` too
   (clock resolution, or a source system that batches timestamps).
   Needed a second, always-resolving tie-break to make the guarantee
   absolute rather than "extremely likely."
3. **`trade_timestamp` DESC, then `source_system` priority ASC** (chosen).
   Event time is the semantically correct primary signal — the record that
   actually happened later should win, not the one that happened to arrive
   at Snowflake later. `source_system` priority is a deliberate,
   documented, extensible fallback (a config list, not a hardcoded
   assumption) for the residual case where even event time ties.

## Evaluation Criteria

- The result must be a pure function of the *set* of conflicting rows, not
  their physical arrival or processing order — this is what
  `test_version_tie_break_deterministic.sql` and the acceptance criteria's
  reversed-order `dbt build` diff both exist to prove.
- No silent fallback: a conflict this policy can't resolve must be loud
  (`merge_versioned_entity` raises if `tie_break_columns` is empty and a
  real conflict exists — never applicable here, since this domain always
  supplies it, but the macro's default behavior is what makes omitting it
  by accident impossible to do silently).
- The policy must be extensible without a code change when a new source
  system is added — `source_system_priority` is a config list precisely so
  a new source can be prioritized by editing `data_contract.yml`, not by
  editing SQL.

## Trade-offs

- `source_system` priority is currently a single-entry list
  (`[MOCK_TRADE_ENGINE]`) — untested against a genuine multi-source
  conflict, since this case study only has one source system. Accepted:
  the mechanism is real and exercised (`generate_trades.py`'s
  `--conflicting-version` flag can emit records with different
  `source_system` values for `count >= 3`),
  it's simply not yet load-bearing in practice.
- Event-time ties broken by source priority rather than, say, a
  reprocessing-timestamp or insertion order — deliberate: those alternatives
  would reintroduce exactly the physical-order-dependence this ADR exists
  to eliminate.

## Consequences

- Every other versioned-entity domain that adopts `merge_versioned_entity`
  must make this same decision explicitly (supply its own
  `tie_break_columns`) — this ADR is the worked example, not a policy that
  applies beyond trades.
- The backfill/late-arrival reprocessing path inherits this determinism for
  free: reprocessing the same historical batch twice, in any order,
  produces the identical `trades_current` state, which is exactly what its
  reconciliation check relies on.

## Rollback Strategy

Changing the tie-break policy (e.g. adding a third fallback column) is a
one-line change to `trades_current.sql`'s `tie_break_columns` argument —
no macro or schema change required. If a specific historical conflict was
resolved incorrectly under an earlier (buggy, pre-this-ADR) build, the fix
is a `trades_current` rebuild from RAW via the backfill path, not a
manual data patch — the pipeline is idempotent by design, so re-deriving
current state is always safe.
