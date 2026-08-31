# Enterprise Data Platform — Trade Domain

A Snowflake-native data platform that ingests, validates, transforms, and
serves trade records end to end: file-based ingestion with dedup and
schema-drift quarantine, a domain-agnostic versioned-entity merge engine,
Airflow orchestration with fail-closed build ordering, dual (Airflow +
Snowflake-native) observability and alerting, role-based masking, a
Streamlit reporting dashboard, backfill/late-arrival reprocessing, and
CI/CD on a pinned Docker image. Built as a submission for a data
engineering case study.

## Getting Started

**[`docs/setup_and_execution_guide.md`](docs/setup_and_execution_guide.md)**
is the full step-by-step walkthrough — prerequisites, environment
variables, and all 10 steps from provisioning through backfill,
troubleshooting, and teardown. Start there. The short version:

```bash
docker build -t trade-platform .
cd domains/trade_platform/terraform && terraform init && terraform apply -var-file=../../../environments/dev.tfvars
```

**Verifying it works**, once you have a Snowflake account and credentials
exported (see the setup guide):

```bash
scripts/dry_run.sh          # offline: terraform validate, dbt parse, Docker build, Python syntax
scripts/regression_test.sh  # live: generates data, runs the full pipeline, asserts key invariants
```

## What This Platform Does

| Capability | Details |
|---|---|
| Data contract & generator | `data_contract.yml` + `generate_trades.py`, simulating four business rules on demand |
| RAW ingestion | PUT + `COPY INTO`, cross-batch `record_hash` dedup — [ADR 0001](docs/adr/0001-ingestion-pattern.md) |
| Native Stream/Task processing | Schema-drift quarantine (`RAW.TRADES_QUARANTINE`) |
| Domain-agnostic merge engine | `platform/dbt_common`'s reusable `merge_versioned_entity` macro — [ADR 0002](docs/adr/0002-generic-merge-macro-design.md) |
| Trade domain dbt models | `stg_trades` → `trades_current`/`rejected_trades` → `trade_status_summary`, masking policies, deterministic tie-break — [ADR 0009](docs/adr/0009-version-tie-break-determinism.md) |
| Zero-copy clone tooling | Fast, isolated environments for CI/dev — [ADR 0003](docs/adr/0003-zero-copy-clone-environment-strategy.md) |
| Airflow orchestration | `trade_pipeline_dag`, `freshness_monitor_dag`, `expire_sweep_dag`, fail-closed build ordering — [ADR 0005](docs/adr/0005-fail-closed-build-ordering-and-freshness-watchdog.md) |
| Observability & alerting | Monitoring views + 4 native `CREATE ALERT`s, dual (Airflow + Snowflake-native) freshness watchdog |
| Streamlit dashboard | `REPORTER` role, masked confidential columns, dedicated `WH_REPORT` warehouse |
| Backfill & late-arrival reprocessing | `backfill_dag.py` — isolated same-day rerun / historical backfill — [ADR 0008](docs/adr/0008-backfill-and-late-arrival-isolation.md) |
| CI/CD | Pinned Docker image, GitHub Actions (`reusable-dbt-ci.yml`, `terraform.yml`) — [ADR 0006](docs/adr/0006-rollback-is-forward-fix-via-git-revert.md) |
| Warehouse & role isolation | Four warehouses, four roles, least-privilege by design — [ADR 0004](docs/adr/0004-warehouse-workload-isolation.md), [ADR 0007](docs/adr/0007-clustering-key-trigger.md) |

## Architecture

Full diagrams, each as both PlantUML (`.puml`) and draw.io (`.drawio`):
[`architecture_hld`](docs/architecture_hld.puml) ([.drawio](docs/architecture_hld.drawio)) (high-level
view — major layers and how they connect), [`architecture`](docs/architecture.puml)
([.drawio](docs/architecture.drawio)) (detailed component view — actual DAGs, dbt models, tables, and
macros), and [`data_flow`](docs/data_flow.puml) ([.drawio](docs/data_flow.drawio)) (data flow with every
decision point). Full rationale: [`docs/design_decisions.md`](docs/design_decisions.md) and the ADRs in
[`docs/adr/`](docs/adr/).

## Repository Structure

- `platform/` — reusable, domain-agnostic building blocks: `terraform_modules/`
  (database/warehouse/role/resource-monitor), `dbt_common/` (the generic
  versioned-entity merge macro and its own genericity-proof tests).
- `domains/trade_platform/` — the trade domain implementation: `data_generator/`,
  `dbt_project/`, `snowflake_native/` (Stream/Task SQL), `orchestration/`
  (Airflow DAGs + Docker Compose), `streamlit_app/`, and this domain's own
  `terraform/` composition of the reusable modules.
- `environments/` — per-environment `.tfvars` (`dev`/`ci`/`prod`).
- `docs/` — architecture diagrams, design decisions, setup guide, and ADRs.
- `snowflake_setup/` — SQL DDL/grants owned outside Terraform (tables,
  masking policies, alerts) plus `bootstrap.sql`, a manual `ACCOUNTADMIN`
  fallback kept in parity with the Terraform path.
- `scripts/` — `validate.sh`/`test.sh`/`build.sh` (run identically by a
  developer locally and by CI, both inside the pinned Docker image),
  `dry_run.sh` (offline verification gate), `regression_test.sh` (live
  end-to-end regression suite).

## Extending to a New Domain

The reuse claim this repo makes — `platform/dbt_common` and
`platform/terraform_modules` are genuinely domain-agnostic, not just
trade-shaped code that happens to be in a shared folder — worked through
for a hypothetical `positions` domain:

1. **Infra**: `domains/positions/terraform/main.tf` composes the same
   `platform/terraform_modules/{snowflake_database,snowflake_warehouse,
   snowflake_role,resource_monitor}` modules `domains/trade_platform/terraform/main.tf`
   does — new schema names, new role names (`POSITIONS_LOADER` etc.), same
   modules, zero changes to the modules themselves.
2. **Merge logic**: a `positions_current.sql` model calls
   `dbt_common.merge_versioned_entity(...)` exactly like
   `trades_current.sql` does — supplying `positions`' own
   `business_key_column` (e.g. `position_id`), `version_column`,
   `effective_date_column`, and whatever `extra_rules`/`tie_break_columns`
   positions-specific validation needs. The macro itself needs zero
   changes — genericity was proven independently by
   `synthetic_versioned_entity_test_model` before any trade-specific code
   ever depended on it.
3. **Operational tables**: `CONTROL.PIPELINE_RUN_LOG`,
   `CONTROL.RECONCILIATION_LOG`, and the `pipeline_run_metadata()`/
   `expire_by_date()` macros are already domain-agnostic (platform-wide,
   not trade-specific) — a `positions` build gets this operational
   plumbing for free, no new tables needed.
4. **CI**: `.github/workflows/ci-positions.yml` would be a second ~15-line
   caller of the same `.github/workflows/reusable-dbt-ci.yml`, passing
   `dbt-project-dir: domains/positions/dbt_project` — the reusable
   workflow itself (Docker build, clone, `dbt build --target ci` on
   `WH_CI`, lint, docs) needs zero changes.
5. **What's genuinely new per domain**: the data contract, the generator,
   the staging model's column list, and any domain-specific rejection
   rules — exactly the parts that *should* differ, and nothing else.

## Known Limitations

Deliberate scope decisions for a trial-account case study, not oversights:

- **`SNOWFLAKE.USAGE_VIEWER` grant isn't Terraform-managed.** The
  `snowflakedb/snowflake` provider (confirmed on 1.2.3) has a reproducible
  bug reading back this specific grant type. Applied via `bootstrap.sql`
  SQL instead; the underlying monitoring capability it grants works either
  way. Revisit if the provider version is ever bumped past 1.2.3.
- **`CONTROL.BACKFILL_LOCK`'s exclusivity isn't Snowflake-enforced.**
  Real exclusivity comes from `INSERT ... WHERE NOT EXISTS`, not a DB
  constraint — a narrow theoretical race exists under truly simultaneous
  triggers. Only matters if backfill triggering ever stops being a human
  running `airflow dags trigger` manually, which is the only path this
  build exercises.
- **CI/CD uses long-lived GitHub Actions secrets, not federated (OIDC)
  credentials.** Standard practice and sufficient for this deliverable;
  worth revisiting before CI ever runs against a real production Snowflake
  account rather than a trial.
- **Pipeline roles authenticate as a personal user, not dedicated service
  accounts.** A trial-account shortcut for `LOADER`/`TRANSFORMER`/etc.;
  production would use dedicated key-pair-auth service users per role.
- **No SCIM/IdP-driven role assignment.** Out of scope — there's no
  identity provider behind a trial account to integrate with.
- **Streamlit runs locally (`streamlit run app.py`), not deployed as
  Streamlit-in-Snowflake.** Matches this case study's own "renders
  locally" bar; noted as the production deployment path.
