# Phase 3 — AWS S3 landing, EventBridge/Lambda scheduling and CI (Airflow local only)


**Status (2026-12-15): Code complete and pushed; cloud partially verified.** S3/IAM/Lambda created, Lambda daily+bootstrap manually verified against S3, CI green, Terraform IaC added with import blocks. MWAA Serverless blocked (`SubscriptionRequiredException`, likely AWS Free plan) — cloud scheduler is EventBridge Scheduler → Lambda daily 13:00 Sydney (ADR-013); Airflow DAGs local Docker only. **Historical acceptance:** 1 of 3 scheduled observations recorded; further daily observation was stopped by project decision on 2026-12-21. Do not reopen this gate.

**Update (2026-12-22, ADR-016):** the second half of the daily chain
(S3 -> Snowflake RAW COPY, then dbt Bronze/Silver/Gold) is scheduled by
GitHub Actions `dbt-daily.yml` at 13:37 Australia/Sydney, 37 minutes after
the Lambda landing. Airflow remains local-Docker only.
**Goal:** Durable cloud landing with reproducible, retry-safe orchestration. (Historical note: at Phase 3 start the Snowflake trial was deliberately not yet registered; it was registered in Phase 4 on 2026-12-15.)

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

The local daily DAG mirrors the cloud chain for development only. In the
cloud the same steps are split: EventBridge/Lambda lands data in S3
(ADR-013) and GitHub Actions runs COPY + dbt (ADR-016). Do not run the
local DAG and the cloud schedule against the same Snowflake target.

## 3.3 Cloud Airflow choice and execution boundary
1. **Historical candidate (not an active task):** Amazon MWAA Serverless in Sydney; verify region availability, supported DAG/operator/runtime/dependency features, IAM, and pricing in the actual account **before** committing. Do not assume all local Airflow operators work unchanged.
2. Keep Airflow as orchestrator; run Python extraction or dbt in a separately packaged runner (Lambda only if runtime, dependency size, networking and duration fit; otherwise an on-demand container task).
3. Validate outbound connectivity to Salesforce/Snowflake for the runner. A public endpoint does not imply free connectivity; calculate Lambda/ECS, logging, data transfer and possible networking costs. Avoid NAT where feasible, but do not claim a universal zero-NAT solution without a network test.
4. Fallback adopted (ADR-013 + ADR-016): MWAA Serverless is blocked on this
   account, so cloud scheduling is EventBridge Scheduler -> Lambda for
   landing plus a GitHub Actions schedule for COPY + dbt. Local Docker
   Airflow remains the portfolio/dev orchestrator. No always-on compute.
5. Historical three-run observation was closed after 1/3; manual dispatch verified 2026-12-22 (PASS=69); the remaining new acceptance is one genuine scheduled 13:37 downstream COPY + dbt run.

## 3.4 GitHub Actions CI
1. CI is `.github/workflows/main.yml` on push/PR: Ruff + pytest only — it does not run dbt. (dbt is checked by local DuckDB builds and the scheduled prod build.)
2. GitHub Actions also runs the production daily transformation
   (`.github/workflows/dbt-daily.yml`, ADR-016): scheduled 13:37
   Australia/Sydney via one timezone-aware cron (`timezone: Australia/Sydney`),
   `workflow_dispatch` for manual reruns, concurrency group `dbt-daily-prod`.
   This supersedes the earlier "CI only / never run production from GitHub
   Actions" rule, which assumed MWAA orchestration. Secrets are limited to
   Snowflake credentials + the OIDC role ARN; no long-lived AWS keys.

## 3.5 Recovery drills and acceptance
- [x] Historical Scheduler observation: 1/3 recorded and closed 2026-12-21; no further three-run gate.
- [ ] Simulated missed day catches up without event gaps.
- [ ] Crash before manifest, after manifest, and after checkpoint all recover without logical duplication.
- [ ] Lock releases on failure; duplicate concurrent run cannot corrupt state.
- [ ] Actual cloud task/runtime compatibility and measured AWS spend documented; do not assert a fixed $1/month total.
- [x] CI passes (green) and Snowflake trial was registered 2026-12-15 (Phase 4).
- [ ] `dbt-daily` scheduled run completes COPY + dbt after a genuine
      13:00 Lambda landing (manual dispatch alone does not prove scheduling).

## Deliverables
S3/IAM setup runbook, `dags/`, Docker Compose, storage/checkpoint code, CI workflow, failure-test evidence and cost log.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.
