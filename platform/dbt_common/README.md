# dbt_common

Domain-agnostic dbt macros shared across the platform. Proved generic here
against a synthetic fixture before any trade-specific model depends on them.

## Macros

- `merge_versioned_entity(...)` — classifies source rows against a current-
  state target (insert / replace / reject), with a deterministic tie-break
  for same-version conflicts. See `macros/merge_versioned_entity.sql` for
  the full parameter list and `docs/adr/0002-generic-merge-macro-design.md`
  for why this is generic rather than trade-specific.
- `log_rejected_record(...)` — appends rejected rows to an audit relation.
- `expire_by_date(...)` — flips ACTIVE rows past their effective date to
  EXPIRED.
- `pipeline_run_metadata()` — `on-run-end` hook, writes one row per model
  to `CONTROL.PIPELINE_RUN_LOG`.
- `generate_query_tag(domain, environment)` — JSON string for cost
  attribution via `QUERY_TAG`.

## Testing this package standalone

```bash
cd platform/dbt_common
dbt seed  --profiles-dir ../../profiles
dbt run   --profiles-dir ../../profiles --select synthetic_versioned_entity_test_model
dbt test  --profiles-dir ../../profiles
```

Requires `snowflake_setup/dbt_common_test_schema_ddl.sql` already applied
(creates the `DBT_COMMON_TEST` schema this package's own tests run
against — kept separate from the trade domain's schemas since this package
isn't trade-specific) and the same `SNOWFLAKE_*` env vars used elsewhere in
this repo.

### The `negative_test` tag — never include it in a normal build

`synthetic_conflict_no_tiebreak_test_model` is **expected to fail** — it
proves `merge_versioned_entity` raises rather than silently picking a
winner when `tie_break_columns` is omitted and a real conflict exists.
It's tagged `negative_test` specifically so it's easy to exclude. Any
"run everything" command in this package (and its CI config) must exclude
it:

```bash
dbt build --profiles-dir ../../profiles --exclude tag:negative_test
```

Run the negative test itself only via its dedicated assertion script,
which asserts the *failure* is correct (and would itself fail if the
model ever built successfully):

```bash
tests/assert_raises_without_tiebreak.sh --profiles-dir ../../profiles
```

## Installing from a consuming project

Today, as a local path dependency in the trade domain's `packages.yml`:

```yaml
packages:
  - local: ../../../platform/dbt_common
```

Macros are then called with the `dbt_common.` namespace prefix, e.g.
`{{ dbt_common.merge_versioned_entity(...) }}`.

### Future: splitting into its own git repo

If this package ever needs to be shared beyond this monorepo (a second
domain, a different team), moving it to its own git repository is a
one-line change in every consuming project's `packages.yml` — no change to
the package's own code, since it's already self-contained (its own
`dbt_project.yml`, no relative references outside its own directory):

```yaml
packages:
  - git: "https://github.com/<org>/dbt_common.git"
    revision: v1.0.0
```

Not built now — the local-path form is sufficient while this is the only
consumer, and premature to stand up a separate repo/release process for a
package with one consumer.
