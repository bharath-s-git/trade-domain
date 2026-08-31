# Design Decisions

This document, together with the ADRs in [`docs/adr/`](adr/), is the
traceable answer to every case-study rubric bullet: correctness/
completeness, appropriate Snowflake feature use, code quality/modularity,
monitoring/error handling/alerting, and clarity of architecture. Each
section below was written at the point the underlying decision was made,
and is kept in sync with what's actually built rather than reconstructed
after the fact.

## Alternatives Considered

Every major architectural fork, what was rejected, and why:

| Decision | Alternative(s) considered | Chosen | Why |
|---|---|---|---|
| Orchestration | Snowflake-native Tasks/Streams only; managed Airflow (Composer) | Self-hosted Airflow, Docker Compose ([`orchestration/`](../domains/trade_platform/orchestration/)) | The case study lists Airflow/Composer as preferred and requires Python-based generation + Streamlit steps native Tasks alone can't drive; self-hosted keeps the case study runnable on a standalone machine without a managed-service dependency |
| Ingestion latency model | True streaming (Snowpipe Streaming / Kafka-fed) | Micro-batch: file + `COPY INTO`, Task-driven ([ADR 0001](adr/0001-ingestion-pattern.md)) | No real upstream event source exists to justify streaming infra for a simulated feed; documented as the natural evolution path in the 10,000x answer below rather than built prematurely |
| Warehouse topology | Single shared warehouse for all workloads | Four isolated warehouses — `WH_INGEST`/`WH_TRANSFORM`/`WH_CI`/`WH_REPORT` ([ADR 0004](adr/0004-warehouse-workload-isolation.md); `WH_REPORT` added via that ADR's addendum) | Isolation is nearly free at XS + 60s auto-suspend, and directly prevents CI/backfill/reporting workloads from queuing behind or starving live production transforms |
| `trades_current` materialization | `view` (always live, no storage); plain `table` (full rebuild every run) | Incremental merge via `merge_versioned_entity` ([ADR 0002](adr/0002-generic-merge-macro-design.md)) | A view re-derives correctness on every query (unnecessary compute); a full-table rebuild grows linearly with trade history — incremental keeps run cost flat as history accumulates, which is also the load-bearing answer to the 10,000x question |
| Version conflict resolution | Bare integer `version` as sole merge key (original design) | `version`, then `trade_timestamp` DESC, then `source_system` priority ([ADR 0009](adr/0009-version-tie-break-determinism.md)) | Bare `version` is only a safe total order under a single authoritative sequencer; this system doesn't guarantee that, so a same-version conflict was previously undefined and order-dependent — now deterministic and replay-safe, which the backfill mechanism's correctness depends on ([ADR 0008](adr/0008-backfill-and-late-arrival-isolation.md)) |
| CI test-data strategy | Static fixture/seed files maintained by hand | Zero-copy clone of a frozen `REFERENCE_SNAPSHOT` ([ADR 0003](adr/0003-zero-copy-clone-environment-strategy.md)) | A clone is real pipeline output (never drifts from the actual schema the way hand-maintained fixtures do) and is near-free/near-instant via Snowflake's copy-on-write |
| Compliance retention mechanism | Snowflake Time Travel `retention_days` as the retention policy | Explicit business policy (append-only `AUDIT`, no purge job), documented separately from Time Travel | Time Travel tops out at 90 days and is a recovery/cost knob, not a compliance-retention mechanism — conflating the two would be a real bug |
| Release rollback | A native "rollback" command / tag-based revert of warehouse state | Git-revert-and-forward-fix through the normal CI gate ([ADR 0006](adr/0006-rollback-is-forward-fix-via-git-revert.md)) | Neither dbt nor Terraform has a true rollback primitive; treating every fix — including reverts — as a normal, tested, reviewed change avoids a second, less-tested "emergency" code path |
| Backfill isolation | Reuse `trade_pipeline_dag`/`WH_TRANSFORM` for reprocessing | Separate `backfill_dag.py` on `WH_CI`, scoped by `reprocess_trade_date`, guarded by `CONTROL.BACKFILL_LOCK` ([ADR 0008](adr/0008-backfill-and-late-arrival-isolation.md)) | A backfill must never contend with today's live run for compute, and must never touch rows outside its target date — no new merge logic, only isolation around re-triggering the already-deterministic merge |

## Validation Logic Per Rule

`domains/trade_platform/data_contract.yml` is the source of truth for the
rules below; the authoritative *implementation* is
[`trades_current.sql`](../domains/trade_platform/dbt_project/models/core/trades_current.sql)'s
call into `merge_versioned_entity` ([ADR 0002](adr/0002-generic-merge-macro-design.md)).
Every rejection is a specific code in `AUDIT.REJECTED_TRADES.rejection_code`,
never a silent drop.

The case study's own four numbered business rules, and their exact
implementation (`data_contract.yml`'s `rule_1`..`rule_4` keys use this same
numbering):

| # | Case study rule | Mechanism | Outcome |
|---|---|---|---|
| 1 | Reject a lower version than existing | `merge_versioned_entity`'s built-in version ranking | Rejected, `RULE_LOWER_VERSION` |
| 2 | Replace on same version (tie-break on conflict) | `tie_break_columns=[trade_timestamp DESC, source_system_priority(source_system) ASC]` ([ADR 0009](adr/0009-version-tie-break-determinism.md)) | Winner accepted; loser rejected, `RULE_TIE_BREAK_LOSS` |
| 3 | Reject a maturity date earlier than today | `merge_versioned_entity`'s built-in `effective_date_column < current_date()` check (`effective_date_column='maturity_date'`) | Rejected, `RULE_EFFECTIVE_DATE_PASSED` |
| 4 | Mark expired once the maturity date has passed | `expire_by_date` macro (`trades_expiry.sql`), run daily by `expire_sweep_dag.py` independent of ingestion | Status transition in place: `ACTIVE` → `EXPIRED` (not a rejection — the row already exists) |

Rule 3 and Rule 4 are easy to conflate since both key off `maturity_date`,
but they fire at different times against different rows: Rule 3 rejects a
*new, incoming* row that's already past maturity before it's ever
accepted; Rule 4 is a status change applied later to a row Rule 3 already
let through, once the calendar catches up to its `maturity_date`. A row
can never hit both — Rule 3 would have kept it out of `CORE.TRADES_CURRENT`
in the first place.

The case study's optional item 5 ("add your own rules if familiar with
trade processing") — implemented as `extra_rules` on the same
`merge_versioned_entity` call, each with its own rejection code:

| Custom rule | Mechanism | Rejection code |
|---|---|---|
| `notional` must be positive | `extra_rules`: `notional <= 0` | `CUSTOM_INVALID_NOTIONAL` |
| `currency` must be a valid ISO code | `extra_rules`: `currency not in (select code from ref_currency_codes)` | `CUSTOM_INVALID_CURRENCY` |
| `counterparty` must not be null | `extra_rules`: `counterparty is null` | `CUSTOM_MISSING_COUNTERPARTY` |
| Intra-batch duplicate | `stg_trades.sql`'s `is_intra_batch_duplicate` flag, checked in `extra_rules` | `CUSTOM_DUPLICATE_IN_BATCH` |
| `trade_date` after the record's own `maturity_date` | `extra_rules`: `maturity_date <= trade_date` | `CUSTOM_INVALID_MATURITY` |

Two more validity checks exist outside the merge macro entirely, since
they act before a row is even a merge candidate:

| Check | Mechanism | Outcome |
|---|---|---|
| Cross-batch duplicate (same content, different file name) | `load_to_snowflake.py`'s `record_hash` check ([ADR 0001](adr/0001-ingestion-pattern.md)) | Not a merge rejection — logged separately to `CONTROL.DUPLICATE_FILE_LOG`, non-fatal |
| Contract-violating payload (schema drift) | The Stream/Task consumer's `is_contract_valid` guard, before the row ever reaches `STAGING` | Not a merge rejection — routed to `RAW.TRADES_QUARANTINE` |

Rule 6 ("log rejected trades for audit") is satisfied structurally, not by
a separate step: every rejection above (Rules 1–3 and every custom rule)
is written to `AUDIT.REJECTED_TRADES` with its specific `rejection_code`
and a `rejected_at` timestamp, by the same `merge_versioned_entity` call
that classified it — there's no code path that rejects a row without also
logging it.

## Tech Stack Rationale

| Layer | Choice | Why |
|---|---|---|
| Warehouse | Snowflake | Case study specifies it; native Streams/Tasks, masking policies, `CREATE ALERT`, and zero-copy clone are all used directly rather than reimplemented in application code |
| Transformation | dbt-core + `dbt-snowflake`, pinned `1.9.4` | Testable, version-controlled SQL with a real macro system (`merge_versioned_entity` is impossible to express cleanly as raw Terraform/SQL scripts) — pinned to the latest stable release available at implementation time |
| Orchestration | Apache Airflow (Docker Compose, LocalExecutor) | See "Alternatives Considered" above |
| Infra-as-code | Terraform (`snowflakedb/snowflake` provider) | Account-level objects (database/schema/warehouse/role/grants) are genuinely declarative; table/stage DDL is deliberately left to SQL/dbt instead (see `domains/trade_platform/terraform/main.tf`'s own header comment) — keeping schema evolution in the same tool that runs the transformations against it |
| Containerization | One pinned `Dockerfile` | Local `scripts/{validate,test}.sh` and CI run inside the identical image — eliminates "works on my machine" drift as its own explicit goal |
| Dashboard | Streamlit, local `snowflake.connector` | Matches the case study's optional-enhancement scope without adding a second, parallel auth mechanism alongside every other script in this repo |
| CI/CD | GitHub Actions | Required by the case study's "public GitHub repo" deliverable; reusable `workflow_call` keeps the domain-specific caller a few lines — the workflow must physically live under `.github/workflows/`, not `platform/ci_templates/`, per GitHub Actions' own `workflow_call` requirement |

## Monitoring

Two independent monitoring surfaces, not one, because they answer two
different questions:

- **Airflow-side** (`on_failure_callback` on both DAGs,
  `freshness_monitor_dag`) answers "did the orchestration layer run, and
  did it succeed?" It has no visibility into anomalies that happen entirely
  inside Snowflake without an Airflow task ever failing.
- **Snowflake-native** (`snowflake_setup/monitoring_views.sql`,
  `snowflake_setup/native_alerts.sql`) answers "is the data plane itself
  healthy?" — and keeps working even if Airflow is down, paused, or was
  never scheduled, which is the actual failure mode a real vendor-feed
  outage looks like. See
  [docs/adr/0005-fail-closed-build-ordering-and-freshness-watchdog.md](adr/0005-fail-closed-build-ordering-and-freshness-watchdog.md).

`monitoring_views.sql` deliberately mixes two data sources by latency
profile, not by convenience:

| Source | Latency | Used for |
|---|---|---|
| `SNOWFLAKE.ACCOUNT_USAGE.*` | ~45min–3hr | Query failures, warehouse credit trend — audit/cost views, not live signals |
| `INFORMATION_SCHEMA.<table_function>()` | Near-real-time, ~7–14 day retention | Task failures, COPY INTO load errors — anything a live dashboard needs fresh |

`CONTROL.V_PIPELINE_FRESHNESS_AND_SUCCESS` is a single freshness/success
dashboard query: one query joining `CONTROL.PIPELINE_RUN_LOG`, the latest
RAW batch's staleness, and the latest `CONTROL.RECONCILIATION_LOG` row, so
an operator (or the Streamlit dashboard) doesn't have to cross-reference
three tables by hand.

Four native `CREATE ALERT`s (`snowflake_setup/native_alerts.sql`), all
owned by `TRANSFORMER` and running on `WH_TRANSFORM`:

1. `ALERT_TASK_FAILURE` — any Task failed in the last hour.
2. `ALERT_HIGH_REJECTION_RATE` — the latest batch's rejection rate exceeds
   5% (a data-quality signal — `rejected_trades` can be non-empty while
   Airflow still reports the whole pipeline "succeeded").
3. `ALERT_DATA_STALENESS` (v2) — Snowflake-native mirror of the
   Airflow-side `freshness_monitor_dag`, deliberately redundant so a down
   Airflow instance doesn't also mean a silent staleness blind spot.
4. `ALERT_RECONCILIATION_MISMATCH` (v2) — fires on any new `mismatch=TRUE`
   row in `CONTROL.RECONCILIATION_LOG`, turning batch-level reconciliation
   from a one-time manual sign-off check into a live operational control.

**Labeled assumptions** (values chosen during implementation, not fixed by
the case study's own rubric):
- 5% rejection-rate threshold on `ALERT_HIGH_REJECTION_RATE` — chosen as a
  plausible "something is actually wrong, not just normal noise" starting
  point, easy to retune once real batch rejection rates are observed.
- `FRESHNESS_SLA_MINUTES` (120, the Airflow watchdog's default) is
  duplicated as a literal in `ALERT_DATA_STALENESS` rather than read from a
  single shared config — the Airflow-side and Snowflake-native watchdogs
  are not wired to the same source of truth for this value (see ADR 0005's
  Consequences section); changing one without the other is a real drift
  risk to watch for.
- All four alerts run on `WH_TRANSFORM` rather than a dedicated alert
  warehouse — each condition is a cheap scalar/`EXISTS` query, so a
  separate warehouse would be over-provisioning at this scale; not
  `WH_CI`, which [ADR 0004](adr/0004-warehouse-workload-isolation.md)
  reserves for clone/CI/backfill workloads specifically.

## Failure handling

Every failure mode this platform actually has a plan for, by layer:

| Failure | Detected by | Response |
|---|---|---|
| A RAW payload violates the ingestion contract | The Stream/Task consumer (`is_contract_valid` guard) | Routed to `RAW.TRADES_QUARANTINE`, never silently NULLed into STAGING |
| A merge candidate loses on version/tie-break, or fails a data-quality rule | `merge_versioned_entity` macro | Logged to `AUDIT.REJECTED_TRADES` with a `rejection_code`, excluded from `CORE.TRADES_CURRENT` |
| The same file content re-arrives under a different file name | `load_to_snowflake.py`'s `record_hash` dedup check | Logged to `CONTROL.DUPLICATE_FILE_LOG` (non-fatal), surfaced via `CONTROL.V_DUPLICATE_FILE_SIGNALS` |
| A dbt model's own test fails mid-build | `dbt build` (fail-closed ordering, ADR 0005) | Downstream models in that run never execute — nothing bad becomes visible in MART |
| RAW/CORE/AUDIT row counts don't reconcile for a batch | `reconcile_batch_counts.py` | Airflow task fails (no silent pass); row logged to `CONTROL.RECONCILIATION_LOG`; `ALERT_RECONCILIATION_MISMATCH` fires |
| A DAG task fails after retries are exhausted | Airflow's `on_failure_callback` (both DAGs) | Email alert via `send_email`, visible in Airflow UI/logs regardless of delivery success |
| No new batch lands within the freshness SLA | `freshness_monitor_dag` **and** the Snowflake-native `ALERT_DATA_STALENESS`, independently | Two separate alerts, deliberately redundant — either can fire even if the other's owning system (Airflow or Snowflake) is the thing that's actually down |
| A Task fails or is silently skipped (e.g. warehouse suspended) | `ALERT_TASK_FAILURE` | Snowflake-native alert — fires even with zero Airflow involvement |
| Late-arriving data / same-day rerun needed | `backfill_dag.py`, scoped by `reprocess_trade_date`, guarded by `CONTROL.BACKFILL_LOCK`, run in isolation on `WH_CI` | `merge_versioned_entity`'s existing version-gated logic re-applied for the target date — no new merge logic, only isolation ([ADR 0008](adr/0008-backfill-and-late-arrival-isolation.md)) |

## 10,000x Scalability

None of the levers below are hypothetical redesigns — each is a config flip
or an already-built mechanism, verified structurally during the module that
built it:

| Lever | Mechanism | Where |
|---|---|---|
| Ingestion throughput | Micro-batch (file + `COPY INTO`) evolves to Snowpipe Streaming / Kafka-fed ingestion without changing `RAW.TRADES_RAW`'s shape or anything downstream of it — the RAW layer's contract (immutable, append-only VARIANT landing) doesn't care how rows arrive | [ADR 0001](adr/0001-ingestion-pattern.md) |
| Warehouse compute | `min_cluster_count`/`max_cluster_count`/`scaling_policy` are already-exposed parameters on the reusable `platform/terraform_modules/snowflake_warehouse` module (defaulted off/`1`) — multi-cluster scale-out on any of the four warehouses is a `.tfvars` value change, not a module rewrite | `domains/trade_platform/terraform/variables.tf` (`transform_max_cluster_count` etc.) |
| Query performance at scale | Clustering key trigger and exact `ALTER TABLE` command already decided, not deferred to "if it becomes slow" | [ADR 0007](adr/0007-clustering-key-trigger.md) |
| Orchestration throughput | Airflow's `LocalExecutor` (this demo's deliberate simplification, see `docker-compose.yml`'s own header comment) swaps to `CeleryExecutor`/`KubernetesExecutor` for worker-level scale-out without touching DAG code — the DAGs themselves don't assume single-machine execution | `domains/trade_platform/orchestration/docker-compose.yml` |
| dbt build time at scale | `dbt build --select` (already used throughout this repo's DAGs, e.g. `--select trades_current rejected_trades trade_status_summary`) is dbt's own selector mechanism for partial builds — a larger project doesn't force a full rebuild every run | `trade_pipeline_dag.py`, `backfill_dag.py` |
| CI/backfill compute | Already isolated onto `WH_CI`, so scaling production (`WH_TRANSFORM`) up independently never inflates CI/backfill cost, and vice versa | [ADR 0004](adr/0004-warehouse-workload-isolation.md) |

## Governance & Operability Decisions

Required for completeness beyond the case study's original three open
questions (failure handling, monitoring, 10,000x):

- **Retention vs. Time Travel**: `AUDIT`'s 90-day `retention_days` (Time
  Travel) is a recovery/cost knob; the actual compliance retention policy
  (append-only, no purge job — `AUDIT` schema has no `DELETE` grant for
  any role, see `domains/trade_platform/terraform/main.tf`'s `role_transformer`
  module block) is a separate, explicit business decision, not implied by
  the Time Travel window — conflating the two would be a real
  governance gap.
- **Masking policy rationale**: `notional`/`counterparty` on
  `CORE.TRADES_CURRENT` and `AUDIT.REJECTED_TRADES` are masked for every
  role except `TRANSFORMER`/`ACCOUNTADMIN`
  (`snowflake_setup/masking_policies.sql`) — enforcing the confidentiality
  classification `data_contract.yml` already declares, extended to
  `REJECTED_TRADES` once the Streamlit dashboard needed `REPORTER` to read it.
- **Enforced `owner`/`steward` metadata**: every Tier-1 dbt model requires
  `meta.owner`/`meta.steward` (`core.yml`, `audit.yml`, `marts.yml`),
  tested by `tests/test_all_models_have_owner.sql` — a missing owner fails
  the build, it isn't just a documentation convention.
- **Rollback-is-forward-fix**: see
  [ADR 0006](adr/0006-rollback-is-forward-fix-via-git-revert.md).
- **Why CI/backfill run on `WH_CI`, never `WH_TRANSFORM`**: see
  [ADR 0004](adr/0004-warehouse-workload-isolation.md) and its addenda.
- **Why local dev and CI run dbt inside the same pinned Docker image**:
  eliminates the class of bug where a developer's laptop and CI silently
  drift onto different `dbt-core`/`dbt-snowflake`/Python versions — the
  literal `docker build .` + `docker run ... dbt --version` acceptance
  test verifies the pinned versions are what's actually running, not just
  declared in a requirements file.
