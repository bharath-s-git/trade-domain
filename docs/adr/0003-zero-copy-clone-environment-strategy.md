# 3. Zero-Copy Clone Environment Strategy

## Decision

Curate one small, deliberately frozen reference dataset
(`TRADE_PLATFORM.REFERENCE_SNAPSHOT`, built once from a single fixed
generator batch run through the real ingestion/processing/transform
pipeline) and give CI/dev environments a working copy of it via
Snowflake's native zero-copy schema clone (`CREATE SCHEMA ... CLONE ...`),
wrapped in `scripts/clone_environment.sh`. `CI_SERVICE` — which the
account foundation deliberately left with zero standing grants on live
schemas — gets exactly the two privileges this needs (read
`REFERENCE_SNAPSHOT`, `CREATE SCHEMA` on the database) here.

## Context

"Every PR gets its own test environment" and "dev environments look like
production" are common architecture-doc claims that never get built,
because a full data reload per environment is slow and expensive, and a
shared mutable dev schema means tests can stomp on each other. The case
study's own rubric asks for this to be a real mechanism, not a paragraph
in `architecture.md`.

## Options Considered

1. **Full data reload per environment** (rejected). Re-running the
   generator and full ingestion/processing/transform pipeline for every CI
   job or dev environment is slow (the whole point of this ADR is
   sub-single-digit-second setup) and non-deterministic unless every run
   pins a seed — and even then, it's real compute cost for something that
   should be nearly free.
2. **One shared, mutable dev/CI schema** (rejected). Concurrent CI runs or
   developers would corrupt each other's state; the "isolation" this
   tooling's own acceptance criteria demands (writing to a clone must
   never mutate the source) doesn't hold at all here.
3. **Snowflake zero-copy clone of a small, curated snapshot** (chosen).
   `CREATE SCHEMA ... CLONE ...` is a metadata-only operation — copy-on-write,
   near-instant regardless of source size, and each clone is fully isolated
   from the source and from every other clone. Keeping the *source*
   (`REFERENCE_SNAPSHOT`) small and deliberately frozen (one fixed batch,
   not the ever-growing accumulation in `RAW.TRADES_RAW`) keeps clone
   creation fast and clone contents predictable/reproducible across runs.

## Evaluation Criteria

- Clone creation must be fast regardless of how large the *live* schemas
  have grown — this is exactly what rules out a real data copy.
- A write to a clone must never be visible in `REFERENCE_SNAPSHOT` or any
  other clone — copy-on-write isolation, not shared mutable state.
- Teardown must be a clean, complete removal (`--drop`), leaving nothing
  behind for CI's ephemeral-schema-per-run usage.
- `CI_SERVICE` must never be able to touch live production schemas to do
  any of this — matching the account foundation's warehouse/role isolation
  design.

## Trade-offs

- `REFERENCE_SNAPSHOT` is a **frozen** snapshot, not a live mirror — a
  clone built from it won't reflect trades generated after the snapshot
  was taken. Accepted: CI/dev environments need *representative,
  deterministic* data to test against, not the latest production state:
  reproducibility across CI runs is the actual requirement, and a moving
  target would undermine it.
- Refreshing `REFERENCE_SNAPSHOT` to a new batch is a manual, deliberate
  action (re-running `snowflake_setup/reference_snapshot.sql` with a new
  `batch_id`), not automatic. Accepted: an unreviewed, automatically
  drifting reference dataset would reintroduce the "unpredictable CI data"
  problem this whole design exists to avoid.
- The four snapshot tables live in one schema with origin-prefixed names
  (`RAW_TRADES_RAW`, `STAGING_TRADES_STAGED`, ...) rather than mirroring
  the real multi-schema layout, since `CREATE SCHEMA ... CLONE` only
  clones a single schema. A clone consumer needs to know this naming
  convention differs from production's `RAW.TRADES_RAW` / `STAGING.
  TRADES_STAGED` layout.

## Consequences

- The CI pipeline gets a real, fast, isolated environment per PR via
  `clone_environment.sh ci_pr_<n>` / `clone_environment.sh ci_pr_<n> --drop`
  instead of a shared or manually-provisioned one.
- The backfill/reprocessing tooling can reuse the same clone mechanism
  for isolated reprocessing runs, on the same `WH_CI` warehouse, without
  new infrastructure.
- Any test written against a clone's schema must reference the
  origin-prefixed table names (`REFERENCE_SNAPSHOT`-style), not assume the
  production `RAW`/`STAGING`/`CORE`/`AUDIT` schema layout carries over.

## Rollback Strategy

Dropping `REFERENCE_SNAPSHOT` and reverting to a full-reload strategy is
possible at any time with no migration: nothing else depends on
`REFERENCE_SNAPSHOT` existing (it's a leaf node — only clones read from
it, and clones are themselves disposable). If clone-based testing turns
out to be insufficient (e.g. a future need to test against *current*
production-scale data), that's an additive change — a second, live-mirror
snapshot mechanism alongside this one, not a replacement of it.
