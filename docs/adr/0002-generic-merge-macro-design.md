# 2. Generic Merge Macro Design

## Decision

Implement the versioned-entity insert/replace/reject/tie-break logic once,
as a domain-agnostic dbt macro (`merge_versioned_entity`, in
`platform/dbt_common`) parameterized by column names and rule lists —
rather than as trade-specific SQL inside the trade domain's own dbt
project. `tie_break_columns` is an explicit extension point: an ordered
list of `{column, direction}` the macro applies only when a genuine
same-version conflict exists, and it *requires* the caller to opt in (an
empty list plus a real conflict raises rather than picking a
nondeterministic winner).

## Context

Every "current state from a versioned source" problem — trades today,
something else tomorrow — needs the same shape of logic: compare an
incoming batch against what's already there, decide insert vs. replace vs.
reject, and (the part almost everyone gets wrong) decide deterministically
when two candidates for the same final state disagree. The case study's
own rubric asks for a *platform* package, not a trade module with reusable
pretensions — the only way to prove genericity is to make a second,
unrelated domain use it, which is exactly what `dbt_common`'s synthetic
fixture (`entity_key`/`entity_version`/`valid_until` — deliberately not
`trade_id`/`version`/`maturity_date`) does before any trade-specific code
ever depends on it.

## Options Considered

1. **Write the merge logic directly in `trades_current.sql`** (rejected).
   Fastest to ship, but there is nothing here that is actually
   trade-specific — the classification logic (LEFT JOIN, rule evaluation,
   tie-break) doesn't reference a single trade column. Duplicating it into
   every future versioned-entity model would mean fixing the same
   correctness bug (see the tie-break discussion below) in N places.
2. **A dbt package with column names hardcoded to trade's schema, "generic
   in spirit"** (rejected). This is the trap: it looks reusable but the
   first real second consumer would immediately need to fork it. Genericity
   that isn't proven against an unrelated domain isn't genericity, it's an
   assumption.
3. **A fully parameterized macro, proved against a synthetic, deliberately
   differently-named fixture before any real domain depends on it**
   (chosen). Forces the parameterization to actually be complete — a
   hardcoded trade column name anywhere would make the synthetic fixture
   test fail immediately, not silently ship a subtle assumption into
   production.

## Evaluation Criteria

- Zero trade-specific identifiers anywhere in `dbt_common` — enforced by
  its own acceptance criteria running the macro against renamed columns.
- The tie-break behavior must be *safe by default*: a domain that doesn't
  configure `tie_break_columns` and hits a real conflict must get a loud
  error, never a silent, order-dependent pick.
- Must compose with dbt's own dependency graph (installable via
  `packages.yml`) rather than requiring copy-paste into each domain.

## Trade-offs

- The macro executes its work via `run_query()` side effects rather than
  returning a plain `SELECT` for dbt's native incremental/merge
  materialization to consume. This is less idiomatic than a standard
  incremental model, but it's what buys the ability to write to *two*
  targets (the current-state table and the rejected-row audit log) from
  one macro call — dbt's built-in incremental strategies only manage one
  target table per model. Accepted: the alternative (two independent
  models each re-deriving the same classification) duplicates the
  correctness-critical logic this ADR exists to keep in one place.
- The tie-break's "no config + real conflict → error" behavior means a
  domain can't silently ship a versioning scheme that doesn't have a
  single authoritative sequencer — it has to make that decision explicit.
  This is deliberate friction: an earlier design let this decision happen
  implicitly (and wrongly) by default.

## Consequences

- `docs/adr/0009-version-tie-break-determinism.md` documents the
  *trade domain's specific* tie-break choice (`trade_timestamp` DESC, then
  `source_system` priority) built on top of this macro's generic
  extension point — this ADR covers why the extension point exists, not
  which columns a given domain plugs into it.
- Any future versioned-entity domain (not just trades) gets insert/
  replace/reject/tie-break correctness for free, without re-deriving or
  re-testing the classification logic.

## Rollback Strategy

If a future domain's needs genuinely don't fit this macro's shape (e.g. a
merge key that isn't a single business key column), that domain writes its
own model-local logic — `dbt_common` isn't a mandatory dependency, just an
available one. No migration is needed for trades specifically unless
`merge_versioned_entity`'s own logic changes, in which case the fix lands
once here rather than in every consuming domain.

## Addendum (live orchestration testing) — statement-ordering correctness bug

A second real bug, distinct from the v4 tie-break fix above: the reject-log
`INSERT`'s `classified_cte` was being evaluated *after* the `MERGE`
statement had already run in the same macro invocation. `classified_cte`'s
`target_rows` sub-query is a live `select * from target_relation`, not a
snapshotted value — so for a brand-new business key with no prior
competitor, the row the `MERGE` had just inserted showed up as a *second*
candidate on the reject-log query's own re-evaluation, racing its own
source row. Depending on which of the two identical-looking rows won an
otherwise-harmless tie-break, the genuine winner could be spuriously
logged to `rejected_log_relation` as `RULE_TIE_BREAK_LOSS` in the very run
that correctly accepted it.

This surfaced via `CONTROL.RECONCILIATION_LOG` reporting
`input != accepted + rejected` on a real live batch — exactly the failure
mode that reconciliation check exists to catch, working as designed.
Fixed by reordering the macro's two `run_query` calls: the reject-log
`INSERT` now runs *before* the `MERGE`, so both read `target_relation` in
the same pre-merge state. `classified_cte`'s own definition is unchanged —
this was a statement-ordering bug, not a classification-logic bug, so
nothing about the Decision/Options/Trade-offs above needed to change.

**Why the synthetic tests didn't catch this**: the genericity proof
(`synthetic_versioned_entity_test_model`) validates that the classification
logic is column-name-agnostic, not the statement-ordering interaction
between two consecutive `run_query()` calls against a live warehouse under
the specific condition of a brand-new business key with zero prior
competitors. This is a reminder that a macro's own unit-style test proving
correctness in isolation doesn't substitute for an end-to-end reconciliation
check against a real batch — the two catch different bug classes.
