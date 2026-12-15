# Phase 3 — AWS S3, Airflow orchestration and CI


**Status (2026-12-15): Code complete and pushed; cloud partially verified.** S3/IAM/Lambda created, Lambda daily+bootstrap manually verified against S3, CI green, Terraform IaC added with import blocks. MWAA Serverless blocked (`SubscriptionRequiredException`, likely AWS Free plan) — cloud scheduler is EventBridge Scheduler → Lambda daily 13:00 Sydney (ADR-013); Airflow DAGs local Docker only. **Pending:** 3 consecutive scheduled runs from 2026-12-16.
**Goal:** Durable cloud landing with reproducible, retry-safe orchestration; no Snowflake trial yet.

## 3.1 S3 and IAM
1. Choose `ap-southeast-2`, unique S3 bucket and `salesforce-cdc/` prefix. Enable bucket versioning, default encryption, block public access.
2. Create prefixes `bootstrap/`, `landing/`, `state/simulator/`, `state/checkpoints/`, `manifests/`. Use least-privilege IAM for landing and state operations.
3. Implement storage adapter with local/S3 backends. Snapshot objects are immutable; manifests list file keys, hashes, counts, event range, object and batch ID.
4. Implement checkpoint compare-and-swap or equivalent single-writer lock; test stale-writer rejection and S3 failure after upload but before manifest/checkpoint.
5. Maintain **separate** extraction and Snowflake load status; a warehouse failure cannot rewind extraction.

## 3.2 Airflow DAGs (local first)
1. Start Docker Compose Airflow, pin Airflow/provider versions, use connections/secrets and task-level retries.
2. Implement manual `salesforce_cdc_bootstrap`: capture boundary → scoped snapshot → parent closure → immutable S3 landing → validation → baseline and CDC overlap reconciliation → bootstrap-ready flag. In Phase 3 without Snowflake, use local/DuckDB equivalents.
3. Implement daily `salesforce_cdc_daily`: acquire lock → run simulator/extract → land/manifest → advance extraction checkpoint → reconcile landing → run local dbt → test → record status → release lock (also on failure).
4. Use logical run date in deterministic batch IDs; disallow overlapping source writers; explicitly decide `catchup` behavior and demonstrate skipped-day recovery.
5. Add structured task logs, run/batch IDs, failed-run alert, and a test that downstream publication is blocked when reconciliation fails.

## 3.3 Cloud Airflow choice and execution boundary
1. **Candidate:** Amazon MWAA Serverless in Sydney; verify region availability, supported DAG/operator/runtime/dependency features, IAM, and pricing in the actual account **before** committing. Do not assume all local Airflow operators work unchanged.
2. Keep Airflow as orchestrator; run Python extraction or dbt in a separately packaged runner (Lambda only if runtime, dependency size, networking and duration fit; otherwise an on-demand container task).
3. Validate outbound connectivity to Salesforce/Snowflake for the runner. A public endpoint does not imply free connectivity; calculate Lambda/ECS, logging, data transfer and possible networking costs. Avoid NAT where feasible, but do not claim a universal zero-NAT solution without a network test.
4. Fallback if managed option fails: local Docker Airflow for the portfolio, or budgeted self-hosted instance; document its always-on costs and operations.
5. Cloud acceptance requires **three actual scheduled runs**, not only successful manual triggers.

## 3.4 GitHub Actions CI
1. Add `.github/workflows/ci.yml` on push/PR: install pinned dependencies, Ruff, pytest, dbt-duckdb build, publish logs/artifacts.
2. Never run the production daily DAG from GitHub Actions. Configure GitHub secrets only for deployments that truly need them.

## 3.5 Recovery drills and acceptance
- [ ] 3 scheduled DAG runs land correct S3 partitions/manifests.
- [ ] Simulated missed day catches up without event gaps.
- [ ] Crash before manifest, after manifest, and after checkpoint all recover without logical duplication.
- [ ] Lock releases on failure; duplicate concurrent run cannot corrupt state.
- [ ] Actual cloud task/runtime compatibility and measured AWS spend documented; do not assert a fixed $1/month total.
- [ ] CI passes and Snowflake trial gate is recorded.

## Deliverables
S3/IAM setup runbook, `dags/`, Docker Compose, storage/checkpoint code, CI workflow, failure-test evidence and cost log.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.
