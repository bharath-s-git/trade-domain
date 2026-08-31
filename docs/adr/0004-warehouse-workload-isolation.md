# 4. Warehouse Workload Isolation

## Decision

Provision three separate Snowflake warehouses — `WH_INGEST`, `WH_TRANSFORM`,
`WH_CI` — instead of one shared warehouse, and hard-assign each workload type
to exactly one of them:

| Warehouse | Workload |
|---|---|
| `WH_INGEST` | Loader script, Stream/Task auto-ingest |
| `WH_TRANSFORM` | Production dbt runs only, via Airflow orchestration |
| `WH_CI` | Zero-copy clone builds, CI/PR pipeline runs, backfill/reprocessing |
| `WH_REPORT` | Streamlit dashboard reads, `REPORTER` role only |

**Addendum:** `WH_REPORT` was added after the Streamlit dashboard's own
rollout discovered `REPORTER` had been granted `USAGE` on none of the
original three warehouses at all — a gap in the original account
foundation that went unnoticed through earlier live testing only because
that test happened to be a query-result-cache hit (no warehouse compute
needed) against a query already run under another role. The original
three-warehouse decision and reasoning below are otherwise unchanged; this
is an extension to a workload class the original design didn't account
for, not a revision of the ingest/transform/CI split.

## Context

Snowflake bills and queues per-warehouse. A single shared warehouse means
every workload competes for the same compute: a CI job or a backfill run can
queue behind — or starve — a live production dbt transform, and conversely a
long-running production job can slow down a developer's PR check. The case
study's 10,000x scalability question also needs an answer that doesn't
require redesigning warehouse topology later.

## Options Considered

1. **One shared warehouse for everything.** Simplest to provision, cheapest
   at the smallest trial scale, but couples unrelated workloads' latency and
   cost to each other.
2. **Two warehouses (production vs. everything else).** Separates prod from
   non-prod, but still lets CI/PR runs contend with clone builds and
   backfill/reprocessing jobs, which have different latency sensitivity than
   ad hoc CI checks.
3. **Three warehouses, one per workload class (chosen).** `WH_INGEST` is
   small and near-continuously active (Stream/Task); `WH_TRANSFORM` is the
   only thing that can affect production data freshness; `WH_CI` absorbs
   everything bursty and non-production (clone, CI, backfill) so none of it
   can ever queue behind a live transform.

## Evaluation Criteria

- Production transform latency must never depend on CI/backfill load.
- Cost must stay trial-appropriate (all three start at `XS`, 60s auto-suspend).
- The design must not require re-provisioning to add multi-cluster scale-out
  later (see `min_cluster_count`/`max_cluster_count`/`scaling_policy` on the
  `snowflake_warehouse` module — a config flip, not a redesign).

## Trade-offs

- Three warehouses means three auto-suspend/auto-resume cycles instead of
  one, which is a marginally higher baseline credit floor than a single
  shared warehouse at the smallest trial scale — accepted, because the
  isolation guarantee is worth more than the small credit delta at this
  volume, and each warehouse auto-suspends after 60s idle so the floor stays
  near zero between runs.
- More Terraform/SQL surface area to provision and monitor (three
  `snowflake_warehouse` resources instead of one) — mitigated by the
  reusable `platform/terraform_modules/snowflake_warehouse` module, so the
  marginal cost per warehouse is one module block, not new code.

## Consequences

- Clone tooling, CI/CD, and backfill are all required to target `WH_CI`
  exclusively — never `WH_TRANSFORM` — as a hard constraint carried forward
  into each of those areas' own acceptance criteria.
- `WAREHOUSE_METERING_HISTORY` becomes a meaningful verification tool: zero
  credit usage attributed to `WH_TRANSFORM` during a CI or backfill run is
  the acceptance test that this isolation actually holds at runtime, not
  just in configuration.

## Rollback Strategy

Collapsing back to fewer warehouses is a Terraform variable/resource change
(remove a `snowflake_warehouse` module block, repoint the workloads that used
it to a remaining warehouse) — no data migration involved, since warehouses
are pure compute with no persisted state. If isolation turns out to be
unnecessary at this scale, the two non-production warehouses (`WH_CI` could
absorb `WH_INGEST`'s role, or vice versa) can be merged in a single PR with no
downstream schema impact.
