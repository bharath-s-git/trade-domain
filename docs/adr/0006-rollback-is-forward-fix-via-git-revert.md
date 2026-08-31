# 6. Rollback Is Forward-Fix via Git Revert

## Decision

dbt (and this platform generally) has no native "rollback" primitive, so
the explicit, documented policy is **forward-fix via `git revert`**, never
a rollback command or a direct edit to `main`:

1. A bad merge to `main` is caught either by the native alerting layer
   (staleness/reconciliation/task-failure) or found manually.
2. The fix is `git revert <bad-commit>`, opened as a normal PR — it goes
   through the *same* `reusable-dbt-ci.yml` gate as any other change, just
   prioritized.
3. A **fast-lane label** (`hotfix`) on that PR skips non-essential lint
   steps (`sqlfluff lint`, `dbt docs generate`) but **never** skips
   `dbt build`'s tests — a revert is not exempt from proving it doesn't
   break something else.
4. Terraform changes are never force-applied to "roll back." A bad
   `terraform apply` is fixed the same way: revert the offending `.tf`
   change, then re-plan/re-apply forward.

## Context

dbt materializes each model with `CREATE OR REPLACE` (or incremental
merges) against live tables — there is no dbt-native "undo the last
deploy" command the way, say, a container orchestrator can roll back to a
previous image digest. `git revert` already exists, is well understood, is
auditable (the revert commit's message documents *why*, distinct from the
original commit), and — critically — produces a change that goes through
the exact same CI gate (`reusable-dbt-ci.yml`) as every other change,
rather than a separate, less-tested "emergency" code path that only gets
exercised during an actual incident.

## Options Considered

1. **A dbt-native "rollback" command/script that restores a prior model
   version from Time Travel (rejected).** Snowflake's Time Travel can
   technically restore a table to an earlier state, but this only fixes
   the *data*, not the *code* — the bad model definition is still on
   `main` and will simply reproduce the same bad output on the next
   scheduled run. It also bypasses CI entirely, restoring state nobody
   re-validated.
2. **Direct hotfix commit to `main`, bypassing PR review (rejected).**
   Fastest in theory, but removes the one thing that actually catches bad
   merges before they ship a second time: `dbt build`'s interleaved tests
   (ADR 0005). An incident is exactly the moment a change needs *more*
   scrutiny on correctness, not less.
3. **`git revert` as a normal PR, with an optional fast-lane label for
   non-essential steps only (chosen).** Keeps the one gate that actually
   matters (`dbt build`'s tests) mandatory on every revert, while letting
   non-blocking steps (lint, docs) be skipped when speed matters more than
   polish during an active incident.

## Evaluation Criteria

- A revert must go through the same test gate as any other change — no
  separate, less-tested "emergency" path.
- The fast lane must only ever skip *non-essential* steps; it must be
  structurally impossible for it to also skip `dbt build`'s tests.
- The policy must cover both dbt/model changes and Terraform changes with
  one consistent mental model (revert-and-reapply-forward), not two
  different rollback stories for two different tools.

## Trade-offs

- A revert PR still has to wait on CI (even fast-laned, `dbt build` still
  runs against a live clone) — slower than a hypothetical instant
  rollback command, accepted because an instant rollback that skips
  testing is exactly how the *next* incident gets created.
- The `hotfix` label is a manual, human judgment call (nothing enforces
  *when* it's appropriate to apply) — accepted as a reasonable trade
  between full ceremony and no ceremony; `dbt build`'s tests remaining
  mandatory regardless is the actual safety net, not the label.

## Consequences

- Every dbt model change must be revertible on its own — this rules out,
  as a matter of practice, silently coupling an irreversible manual step
  (e.g. a one-off `ALTER TABLE` run by hand outside dbt) to a model change
  that `git revert` alone couldn't undo.
- `platform/ci_templates/reusable-dbt-ci.yml` must recognize the `hotfix`
  label and conditionally skip only the lint/docs steps — a workflow bug
  that accidentally also skips `dbt build` on a hotfix-labeled PR would
  silently defeat this entire ADR.
- Terraform state is never manually edited to "undo" a bad apply — the
  same revert-and-reapply-forward story applies there too, verified by
  `.github/workflows/terraform.yml`'s `plan`-on-PR step showing the
  reverting diff before it's approved.

## Rollback Strategy

This ADR's own subject *is* the rollback strategy — there is no further
rollback beneath it. If forward-fix-via-revert itself proves wrong in
practice (e.g. Snowflake ships a genuinely dbt-integrated rollback
primitive later), replacing this policy is itself a PR that goes through
the same `git revert`-friendly process this ADR describes: no
special-cased migration needed.
