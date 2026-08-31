# Trade Data Platform

## What This Is

A Snowflake-native data platform that ingests, validates, transforms, and
serves trade records for a financial services organization. Trade files
arrive daily, are loaded into Snowflake, processed through Snowflake's own
Stream/Task change-data-capture primitives, validated and transformed
through dbt, and exposed through a governed, monitored, and orchestrated
pipeline — with valid trades queryable for reporting and rejected trades
retained separately for compliance.

The platform is organized in two layers:

- A **reusable platform layer** (`platform/`) — Terraform modules and a
  dbt package with no trade-specific knowledge at all, proved generic
  against a synthetic fixture before any real domain used them.
- A **trade domain** (`domains/trade_platform/`) — the actual data
  generator, dbt models, Snowflake-native SQL, Airflow orchestration, and
  dashboard that compose the platform layer into a working trade pipeline.

## Data Flow

```
generate_trades.py → PUT + COPY INTO → RAW.TRADES_RAW
    → Stream + Task → STAGING.TRADES_STAGED
    → dbt (stg_trades → trades_current / rejected_trades)
    → CORE.TRADES_CURRENT (valid, current state)
    → AUDIT.REJECTED_TRADES (rejected, reason-coded)
    → MART.TRADE_STATUS_SUMMARY (aggregated) → Streamlit dashboard
```

Every stage is idempotent and independently re-runnable: reloading the
same file is a no-op (Snowflake's own load-history skip), reprocessing a
batch re-derives the same classification every time, and a historical
date can be rebuilt from RAW without touching any other date's data.

## Data Ingestion

`generate_trades.py` simulates a trade source: a configurable-size batch
of trade records written as newline-delimited JSON, covering the full mix
of accept/reject/tie-break/duplicate scenarios on demand (not just the
happy path), plus dedicated modes for replaying a file byte-for-byte,
generating a late-arriving file for a past date, and generating a
same-version conflict between two or more records.

`load_to_snowflake.py` loads a generated file into Snowflake via `PUT` +
`COPY INTO`, landing the full JSON payload as `VARIANT` with no
transformation. Snowflake's own file-name+hash load history makes
re-running against an identical file path a safe no-op; a separate
`record_hash` check catches the same content re-arriving under a
*different* file name and logs it to `CONTROL.DUPLICATE_FILE_LOG` without
blocking the load.

## Data Processing & Validation

A Snowflake Stream on `RAW.TRADES_RAW` tracks newly landed rows; a
scheduled Task flattens contract-valid rows into `STAGING.TRADES_STAGED`
and routes contract-violating rows (missing required fields, malformed
dates) to `RAW.TRADES_QUARANTINE` instead of silently dropping or
NULL-ing them.

From `STAGING`, dbt applies the business rules, each producing a specific,
auditable outcome:

| Rule | Behavior | Result |
|---|---|---|
| Lower version | A record whose version is lower than the current known version for that `trade_id` | Rejected — `RULE_LOWER_VERSION` |
| Same version | A record whose version equals the current known version replaces it; a tie between two same-version records resolves by `trade_timestamp` (most recent wins), then `source_system` priority if the timestamp also ties | Winner replaces; loser rejected — `RULE_TIE_BREAK_LOSS` |
| Maturity before today | A record whose `maturity_date` is already before today | Rejected outright — `RULE_EFFECTIVE_DATE_PASSED` |
| Maturity has passed | An already-accepted, `ACTIVE` trade whose `maturity_date` has since passed | Status transition on the existing row — `ACTIVE` → `EXPIRED`, run daily independent of ingestion |
| `notional` must be positive | `notional <= 0` | Rejected — `CUSTOM_INVALID_NOTIONAL` |
| `currency` must be valid | Not in the seeded ISO 4217 reference | Rejected — `CUSTOM_INVALID_CURRENCY` |
| `counterparty` required | Null `counterparty` | Rejected — `CUSTOM_MISSING_COUNTERPARTY` |
| Intra-batch duplicate | Exact duplicate (`trade_id`, `version`, content) within one batch | Rejected — `CUSTOM_DUPLICATE_IN_BATCH` |
| Trade date after maturity | `trade_date` later than the record's own `maturity_date` | Rejected — `CUSTOM_INVALID_MATURITY` |

Every rejection — required or custom — is written to
`AUDIT.REJECTED_TRADES` with its rejection code and a timestamp, by the
same operation that classified it. There's no code path that rejects a
row without logging why.

## Data Storage

`CORE.TRADES_CURRENT` holds one row per `trade_id`: the current accepted
version, with a `status` of `ACTIVE` or `EXPIRED`. `AUDIT.REJECTED_TRADES`
holds every rejected record with its rejection code, kept separately and
never merged into the valid-trade table. Both tables carry `notional` and
`counterparty` under column-level masking policies, visible in full only
to the pipeline's own service role; every other role sees them masked.

## Orchestration & Monitoring

Apache Airflow (Docker Compose, `LocalExecutor`) runs four DAGs:

- **`trade_pipeline_dag`** — generate → load → consume → build core models
  → reconcile → build marts, with a `dbt build` (not `dbt run` then
  `dbt test`) so a failing test on an early model stops the run before
  anything downstream of it executes.
- **`freshness_monitor_dag`** — runs every 15 minutes, independent of the
  main pipeline, and raises if no new batch has landed within the SLA
  window — it still fires even if the main DAG is broken or was never
  scheduled.
- **`expire_sweep_dag`** — runs daily, flips matured trades from `ACTIVE`
  to `EXPIRED`, and rebuilds the summary mart so the dashboard reflects it.
- **`backfill_dag`** — manually triggered with a target date, reprocesses
  a historical or same-day batch in isolation from the live pipeline.

Every task retries with exponential backoff, and every DAG emails an
alert on final failure. Snowflake itself carries a second, independent
alerting surface: four native `CREATE ALERT` objects (task failure, high
rejection rate, data staleness, reconciliation mismatch) that fire
straight from Snowflake via `SYSTEM$SEND_EMAIL`, so a failure is still
caught even if Airflow itself is down. Pipeline health is queryable
through dedicated monitoring views built on Snowflake's own
`INFORMATION_SCHEMA` and `ACCOUNT_USAGE` administrative views — task
failures, `COPY INTO` load errors, warehouse credit trend, and one
combined freshness/reconciliation view.

Every batch is reconciled after processing: input row count is checked
against accepted + rejected counts, and any mismatch is both logged to
`CONTROL.RECONCILIATION_LOG` and alerted on — the same check runs after a
backfill, scoped to the backfilled date instead of a single batch.

## Dashboard

A Streamlit application, run locally, connects as a masked-view role and
shows active/expired/rejected trade counts, notional exposure by
instrument type, and a breakdown of rejection reasons — reading the same
`notional`/`counterparty` masking every other non-privileged role sees.

## Infrastructure as Code

Terraform provisions the Snowflake account foundation: the database and
its six schemas, four warehouses each sized and isolated for a distinct
workload (ingestion, production transforms, CI/backfill/clone, reporting),
four roles under least-privilege grants, resource monitors, and governance
tags. A parallel plain-SQL script (`bootstrap.sql`) produces the same
object set for an environment without Terraform access. Table, stage, and
alert DDL is deliberately left to SQL/dbt rather than Terraform, keeping
schema evolution in the same tool that runs the transformations against
it.

## CI/CD

A pinned Docker image (fixed `dbt-core`/`dbt-snowflake` versions) is what
both a developer's local run and CI run inside, eliminating
version drift between the two. GitHub Actions runs two pipelines: a dbt
workflow that builds the pinned image, clones an isolated ephemeral schema
via Snowflake zero-copy clone, runs `dbt build` against it, lints, and
generates docs, tearing the clone down afterward whether the run passed
or failed; and a Terraform workflow that plans and comments on every pull
request, applying only on merge to `main` behind a required-reviewer gate.

## Operational Design

**File arrival delays, data quality problems, and task failures** are each
handled by a distinct, purpose-built mechanism rather than one general
catch-all: `freshness_monitor_dag` and its native-alert counterpart both
watch for a batch not arriving; contract-shape violations are quarantined
at the Stream/Task layer, not silently dropped; every business-rule
rejection is logged with a specific code; Airflow retries with backoff
before alerting; `dbt build`'s fail-closed ordering stops a bad model from
propagating; and reconciliation continuously checks that input, accepted,
and rejected counts actually balance.

**Monitoring pipeline health via Snowflake's administrative views** means
the platform never depends solely on Airflow's own view of itself:
`INFORMATION_SCHEMA.TASK_HISTORY` and `COPY_HISTORY` surface task and load
failures in near-real time; `SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY` and
`WAREHOUSE_METERING_HISTORY` surface query failures and credit trend; and
four `CREATE ALERT` objects act directly on those signals from inside
Snowflake, independent of whether Airflow is even running.

**Scalability to 10,000x the current trade/file volume** is a set of
already-exposed configuration changes, not a future redesign: warehouse
multi-cluster scale-out (`min_cluster_count`/`max_cluster_count`/
`scaling_policy`) is a `.tfvars` value; the incremental merge means run
cost stays flat as history accumulates rather than growing with it;
ingestion can move from micro-batch `COPY INTO` to Snowpipe Streaming
without changing `RAW.TRADES_RAW`'s shape or anything downstream of it;
Airflow's `LocalExecutor` swaps to `CeleryExecutor`/`KubernetesExecutor`
for worker-level scale-out without touching DAG code; and a clustering key
and its exact `ALTER TABLE` command are already decided for when query
pruning starts to matter, not deferred to "if it becomes slow."

## Beyond the Base Requirements

A few things this platform does that weren't explicitly asked for, kept
because they're standard practice on a production data platform of this
shape:

- **A genuinely reusable platform layer, not just organized folders.**
  `platform/dbt_common`'s merge macro and `platform/terraform_modules`'s
  infrastructure modules carry zero trade-specific knowledge — proved
  generic by running the merge macro against a synthetic fixture with
  renamed columns (`entity_key`/`entity_version`/`valid_until`) before any
  trade-specific model ever depended on it. A second domain reuses both
  layers unchanged: new schema names, new business rules, same macro, same
  Terraform modules, same reusable CI workflow.
- **Deterministic conflict resolution beyond "replace on same version."**
  Two records for the same `trade_id` can arrive with the identical
  version — the case study's own "replace" rule doesn't say which one
  wins. This platform resolves that deterministically and
  order-independently: most recent `trade_timestamp` wins, `source_system`
  priority as the final tie-break if timestamps also tie, and an
  unconfigured domain that hits a genuine conflict gets a loud error
  instead of a silent, arrival-order-dependent pick.
- **Compute and blast-radius isolation.** Four warehouses (ingestion,
  production transform, CI/clone/backfill, reporting) and four
  least-privilege roles mean a CI run, a backfill, or a dashboard query
  can never queue behind or contend with a live production transform, and
  no role has standing write access to data it doesn't need.
- **Zero-copy clone test environments.** CI and local dev get a real,
  isolated copy of a frozen reference dataset via `CREATE SCHEMA ... CLONE`
  — near-instant regardless of source size, and never a shared mutable
  schema two concurrent runs could corrupt.
- **Column-level governance, enforced, not just documented.** `notional`
  and `counterparty` are marked confidential in the data contract and
  actually masked via Snowflake masking policies on every table that
  carries them, including the audit table — a declared classification
  that isn't backed by an enforced policy is just a comment.
- **Backfill and late-arrival reprocessing as a first-class, isolated
  path.** A dedicated DAG reprocesses a historical or same-day batch on
  its own warehouse, scoped strictly to its target date, guarded by a
  concurrency lock against the live pipeline touching the same date at the
  same time — not a manual one-off procedure.
- **Two independent alerting surfaces.** Airflow-side alerting and
  Snowflake-native alerting deliberately overlap on staleness and
  reconciliation checks, so a failure of either system alone still leaves
  the other able to fire.
- **Every non-obvious design decision recorded where it was made.** Nine
  Architecture Decision Records (`docs/adr/`) capture the alternatives
  considered and the trade-offs accepted for each major design fork —
  warehouse isolation, the merge macro's genericity, zero-copy clone
  strategy, fail-closed build ordering, rollback policy, backfill
  isolation, and version tie-break determinism among them.

## Tech Stack

| Layer | Choice |
|---|---|
| Warehouse | Snowflake — Streams, Tasks, masking policies, native `CREATE ALERT`, zero-copy clone |
| Transformation | dbt-core + dbt-snowflake |
| Orchestration | Apache Airflow (Docker Compose, `LocalExecutor`) |
| Infrastructure as Code | Terraform (`snowflakedb/snowflake` provider) |
| Containerization | One pinned Docker image, shared by local runs and CI |
| Dashboard | Streamlit |
| CI/CD | GitHub Actions |

Full rationale for each choice, and the alternatives considered, is in
[`docs/design_decisions.md`](docs/design_decisions.md).

## Repository Layout

- `platform/` — the reusable platform layer: Terraform modules and the
  domain-agnostic dbt package.
- `domains/trade_platform/` — the trade domain: data generator, dbt
  project, Snowflake-native SQL, Airflow orchestration, Streamlit app, and
  this domain's own Terraform composition.
- `environments/` — per-environment Terraform variables.
- `snowflake_setup/` — SQL DDL and grants owned outside Terraform.
- `scripts/` — build, validate, test, dry-run, and regression-test
  scripts, run identically by a developer locally and by CI.
- `docs/` — architecture diagrams, design rationale, the setup guide, and
  the ADRs.

## Documentation Index

| Document | Contents |
|---|---|
| [`README.md`](README.md) | Getting started, verification commands, capability table |
| [`docs/setup_and_execution_guide.md`](docs/setup_and_execution_guide.md) | Full step-by-step setup and execution walkthrough |
| [`docs/design_decisions.md`](docs/design_decisions.md) | Validation logic per rule, tech stack rationale, failure handling, monitoring, and 10,000x scalability |
| [`docs/architecture_hld.puml`](docs/architecture_hld.puml) / [`.drawio`](docs/architecture_hld.drawio) | High-level architecture — major layers and how they connect |
| [`docs/architecture.puml`](docs/architecture.puml) / [`.drawio`](docs/architecture.drawio) | Detailed component architecture — actual DAGs, dbt models, tables, and macros |
| [`docs/data_flow.puml`](docs/data_flow.puml) / [`.drawio`](docs/data_flow.drawio) | Data flow with every decision point |
| [`docs/adr/`](docs/adr/) | Architecture Decision Records for each major design fork |
