# Phase 0 — Repository baseline and migration audit


**Status (2026-12-15): Complete.** Audit in `phase-0-audit.md`; architecture + plans pushed to `main`.
**Goal:** Establish a reproducible starting point before changing implementation. **Estimate:** 0.5–1 day.

## Steps
1. Clone `Angelahefan/salesforce-batch-aws-snowflake`; create a feature branch. Inventory tracked files using `git ls-files` and record existing entrypoints, simulator state, ingestion logic, dbt project, legacy `dbt-dags/`, SQL, and workflows.
2. Create `docs/architecture.md` from the approved architecture and `docs/plans/` containing this plan. Do not silently replace user code.
3. Write `docs/plans/phase-0-audit.md` with columns: path, current purpose, keep/rewrite/archive, target phase, reason. Mark legacy scheduler for archival in Phase 3, not immediate deletion.
4. Select Python 3.11 or 3.12, pin direct dependencies in `requirements.txt` (no `requirements-dev.txt` — it was deleted); define `.python-version` or `pyproject.toml`; configure Ruff and pytest.
5. Add `.env.example` with placeholders (`INITIAL_LOAD_CUTOFF`, `SOURCE_MODE`, `S3_BUCKET`, `SNOWFLAKE_*`) and `.gitignore` for secrets, `.duckdb`, SQLite, and generated Parquet.
6. Add a short README describing local setup, phases, and architecture link.

## Commands / evidence
```bash
python --version
git status --short
python -m pytest -q
ruff check .
```
If tests do not yet exist, record baseline failures honestly rather than calling them green.

## Acceptance
- [x] Architecture and plan index committed; clean clone can install pinned dependencies.
- [x] Audit covers every pre-existing pipeline component and legacy DAG.
- [x] No credentials or local state files tracked; baseline status recorded.

## Deliverables
`docs/plans/phase-0-audit.md`, dependency/config files, updated README, commit hash.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.
