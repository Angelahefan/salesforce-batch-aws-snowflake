# Salesforce CDC Analytics Pipeline

A daily-batch CRM change-data-capture (CDC) analytics pipeline: a Salesforce-shaped scenario simulator emits canonical CDC events, which land as immutable Parquet in Amazon S3 and are modelled with dbt into SCD1 current state, event-derived SCD2 history, and Kimball Gold marts (DuckDB locally, Snowflake in the cloud).

Architecture and decisions: [`docs/architecture.md`](docs/architecture.md) (ADR-013 EventBridge/Lambda landing, ADR-014 simulator source, ADR-015 Terraform, ADR-016 GitHub Actions daily COPY + dbt). Phase plans: [`docs/plans/`](docs/plans/implementation-plan.md).

## Architecture summary

```text
Scenario simulator (Salesforce-shaped CDC source)
  CREATE / UPDATE (partial) / DELETE / UNDELETE
  Account · Contact · Opportunity · OpportunityLineItem
        |
  Canonical CDC envelope (event_key, replay_id, changed_fields, payload)
        |
  Bootstrap: June-2026 scoped snapshot (initial_load_cutoff,
  default 2026-06-01T00:00:00Z) + relationship closure
        |
  Immutable Parquet + manifests + dual checkpoints
  (extract checkpoint vs warehouse load watermark)
  [cloud: EventBridge Scheduler 13:00 Sydney -> Lambda -> S3]
        |
  Snowflake RAW via manifest-driven COPY loader
  [cloud: GitHub Actions dbt-daily 13:37 Sydney, ADR-016]
        |
  dbt Bronze (typed + quarantine)
    -> Silver (dedup, ordered application, SCD1 current/active,
       event-derived SCD2 history, baseline never backdated)
    -> Gold (dim_account/contact/stage/date,
       fct_opportunity, fct_opportunity_line_item, agg_sales_pipeline)
```

Key semantics: absent field in a partial UPDATE = unchanged, explicit null = cleared; DELETE is a tombstone retained in current/history but excluded from active views; snapshot baseline `valid_from` is the observed time with `history_origin='INITIAL_SNAPSHOT'`, never backdated to the cutoff.

## Run locally

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt pytest ruff dbt-duckdb duckdb pyarrow boto3
pytest tests/ -q          # 71 tests
ruff check ingestion tests dags lambda bootstrap salesforce_simulator
python run_local_pipeline.py   # simulator -> local landing -> DuckDB raw
cd dbt && dbt build --target local   # expected PASS=69 (PASS=68 was the
                                     # pre-customer_segment result, 2026-12-16)
```

Airflow DAGs (`dags/salesforce_cdc_bootstrap.py`, `dags/salesforce_cdc_daily.py`) run locally via `docker-compose.yml` (Airflow 3.1.3) for development and demonstration.

## Cloud layout (AWS ap-southeast-2)

- **S3** bucket `angela-salesforce-cdc`, prefix `salesforce-cdc/` (bootstrap snapshots, landing Parquet, manifests, simulator state, checkpoints); versioning + SSE-S3 + block public access.
- **Lambda** `salesforce-cdc-runner` (Python 3.12, arm64, no VPC): runs simulator/extract/bootstrap steps; simulator state syncs to/from S3 with conditional puts.
- **EventBridge Scheduler** `salesforce-cdc-daily`: daily 13:00 Australia/Sydney → Lambda `{"step": "daily", "logical_date": "<aws.scheduler.scheduled-time>"}`.
- **Terraform** in `terraform/` codifies bucket/IAM/Lambda/schedule (ADR-015). Adoption was **applied on 2026-12-17** (zero-rebuild import of the existing resources, remote S3 state, second plan clean); routine manual Lambda zip uploads are retired — `source_code_hash` makes apply update the function code.
- **GitHub Actions CI** (`.github/workflows/main.yml`): ruff + pytest only on push/PR — CI does **not** run dbt. Terraform changes deploy via `.github/workflows/terraform-deploy.yml` (OIDC, plan then apply behind the `production` approval gate, verified working 2026-12-18; CI green).
- **Daily downstream (ADR-016, pending deployment):** `.github/workflows/dbt-daily.yml` at 13:37 Australia/Sydney — readiness check for the day's four completed manifests (one per object), then the Snowflake COPY loader, then `dbt build --target prod`. AWS access uses a dedicated least-privilege OIDC role (`salesforce-cdc-dbt-daily`, option A selected 2026-12-22; `terraform/dbt_daily_role.tf`), not the Terraform CI role, and no reviewer-gated environment. Not yet deployed/verified: secrets, first manual smoke run, and first genuine scheduled run are still open.

MWAA Serverless was the original cloud-orchestration choice but workflow creation failed with `SubscriptionRequiredException` (likely AWS Free account plan), so EventBridge → Lambda is the cloud scheduler and Airflow is local-only (ADR-013). Trade-off: no cloud catchup; a missed day is manually re-invoked for that logical date, safe because steps are idempotent.

## Honest status (2026-12-22)

| Area | Status |
|---|---|
| Phase 0 audit | ✅ Complete |
| Phase 1 simulator + bootstrap + extract | ✅ Complete, pushed, tests green |
| Phase 2 dbt Bronze/Silver/Gold (DuckDB) | ✅ Complete; historical `dbt build` PASS=68 (2026-12-15/16, before `customer_segment`) |
| Phase 3 S3/storage/manifests/checkpoints, DAGs, Lambda, CI, Terraform | ✅ Code complete; CI green |
| Lambda daily + bootstrap against S3 | ✅ Manually verified 2026-12-15 (10 events; snapshot 16 rows, closure 2) |
| Scheduled EventBridge acceptance | ⚪ Closed at **1/3** — day 1 passed 2026-12-19; daily observation was stopped by project decision on 2026-12-21 and the gate is not reopened. Do not claim 3/3. (Earlier failures: 2026-12-16 stale manually-uploaded Lambda zip, 2026-12-18 Terraform-escaped Scheduler placeholder; both fixed, manual reruns never counted.) |
| Phase 4 Snowflake | ✅ Live — trial account (to about 2027-01-14), `snowflake/01_setup.sql` run, S3 stage LIST + COPY into RAW verified 2026-12-15, `dbt build --target prod` PASS=68 with reconciliation 2026-12-16 (historical, pre-`customer_segment`) |
| `customer_segment` schema change | 🟡 Merged to `main` 2026-12-21 (`9be09a5`, simulator → Silver → `dim_account` + accepted-values test); verification pending the next dbt run — expected **PASS=69**, new Account `Enterprise`, older/UNKNOWN rows NULL |
| Terraform adoption (ADR-015, [Phase 6](docs/plans/phase-6-terraform-adoption.md)) | ✅ Applied 2026-12-17 (zero-rebuild adoption, hash-update proof + revert, remote state); CI plan/apply green and `production` approval gate verified 2026-12-18; manual zip uploads retired |
| Daily COPY + dbt (ADR-016) | 🟡 Approved 2026-12-22, role A (dedicated OIDC role); `dbt-daily.yml` 13:37 Sydney pending deployment, secrets and first scheduled-run verification |
| Phase 5 real Salesforce CDC | ⚪ Dormant optional extension — adapter fixture-tested only; **no real Salesforce org is used**, simulator is the source (ADR-014) |
| MWAA Serverless | ⚪ Blocked in account; dormant design note in `docs/mwaa-serverless.md` |
