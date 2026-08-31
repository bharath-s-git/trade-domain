# ci_templates/

This directory was originally intended as the home for the reusable dbt CI
workflow. GitHub Actions requires any `workflow_call`-triggered reusable
workflow to physically live under `.github/workflows/` in the calling repo
— a file here can't be invoked via `uses:` from `ci-trade-platform.yml` at
all.

The actual reusable workflow is at
[`.github/workflows/reusable-dbt-ci.yml`](../../.github/workflows/reusable-dbt-ci.yml).
This directory is kept (rather than removed) so the original intended
location still resolves to something explaining the redirect, instead of a
404.
