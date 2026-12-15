# CI workflow proposal — paste-ready `.github/workflows/ci.yml`

The GitHub App used by Muse cannot push `.github/workflows/*`.
Angela: create the file in the GitHub web UI (Add file → Create new
file → path `.github/workflows/ci.yml`) and paste the YAML below.

CI only: lint, pytest, dbt-duckdb build on push/PR. GitHub Actions never
schedules the production daily DAG (architecture §7).

```yaml
name: CI

on:
  push:
    branches: [main]
  pull_request:

concurrency:
  group: ci-${{ github.ref }}
  cancel-in-progress: true

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
          cache: pip
      - name: Install dependencies
        run: |
          python -m pip install --upgrade pip
          pip install ruff pytest pyarrow duckdb dbt-duckdb
      - name: Ruff
        run: ruff check .
      - name: Pytest
        run: python -m pytest tests/ -q
      - name: Generate local demo data
        env:
          SIMULATOR_DB_PATH: ${{ runner.temp }}/sim.db
          LOCAL_LANDING_ROOT: ${{ runner.temp }}/landing
        run: python run_local_pipeline.py
      - name: Load DuckDB raw + dbt build (local target)
        env:
          LOCAL_LANDING_ROOT: ${{ runner.temp }}/landing
          LOCAL_WAREHOUSE_PATH: ${{ runner.temp }}/warehouse.duckdb
        run: |
          python -m ingestion.local_warehouse_loader
          dbt build --project-dir dbt --profiles-dir dbt --target local
```

Notes:
- Pin exact versions once CI is green (ruff/pytest/pyarrow/dbt-duckdb).
- No secrets needed: local storage backend + DuckDB only.
- Legacy `deploy_main.yml` / `pr_checks.yml` (Snowflake cron deploy,
  MEDIUM warehouse) must be disabled/deleted in the web UI before any
  Snowflake trial registration — see Phase 0 audit cost traps.
