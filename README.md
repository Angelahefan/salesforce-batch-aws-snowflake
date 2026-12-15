# Salesforce CDC Analytics Pipeline

A daily-batch CRM change-data-capture (CDC) analytics pipeline: a Salesforce-shaped scenario simulator emits canonical CDC events, which land as immutable Parquet in Amazon S3 and are modelled with dbt into SCD1 current state, event-derived SCD2 history, and Kimball Gold marts (DuckDB locally/CI, Snowflake in the cloud phase).

Architecture and decisions: [`docs/architecture.md`](docs/architecture.md) (baseline + §15 final-state addendum, ADR-013/014). Phase plans: [`docs/plans/`](docs/plans/implementation-plan.md).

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
pytest tests/ -q          # 68 tests
ruff check ingestion tests dags lambda bootstrap salesforce_simulator
python run_local_pipeline.py   # simulator -> local landing -> DuckDB raw
cd dbt && dbt build --target local   # PASS=68
```

Airflow DAGs (`dags/salesforce_cdc_bootstrap.py`, `dags/salesforce_cdc_daily.py`) run locally via `docker-compose.yml` (Airflow 3.1.3) for development and demonstration.

## Cloud layout (AWS ap-southeast-2)

- **S3** bucket `angela-salesforce-cdc`, prefix `salesforce-cdc/` (bootstrap snapshots, landing Parquet, manifests, simulator state, checkpoints); versioning + SSE-S3 + block public access.
- **Lambda** `salesforce-cdc-runner` (Python 3.12, arm64, no VPC): runs simulator/extract/bootstrap steps; simulator state syncs to/from S3 with conditional puts.
- **EventBridge Scheduler** `salesforce-cdc-daily`: daily 13:00 Australia/Sydney → Lambda `{"step": "daily", "logical_date": "<aws.scheduler.scheduled-time>"}`.
- **Terraform** in `terraform/` codifies bucket/IAM/Lambda/schedule with import blocks for the existing resources.
- **GitHub Actions CI**: ruff + pytest + dbt-duckdb build on push/PR (CI only, not the scheduler).

MWAA Serverless was the original cloud-orchestration choice but workflow creation failed with `SubscriptionRequiredException` (likely AWS Free account plan), so EventBridge → Lambda is the cloud scheduler and Airflow is local-only (ADR-013). Trade-off: no cloud catchup; a missed day is manually re-invoked for that logical date, safe because steps are idempotent.

## Honest status (2026-12-15)

| Area | Status |
|---|---|
| Phase 0 audit | ✅ Complete |
| Phase 1 simulator + bootstrap + extract | ✅ Complete, pushed, tests green |
| Phase 2 dbt Bronze/Silver/Gold (DuckDB) | ✅ Complete, `dbt build` PASS=68 |
| Phase 3 S3/storage/manifests/checkpoints, DAGs, Lambda, CI, Terraform | ✅ Code complete; CI green |
| Lambda daily + bootstrap against S3 | ✅ Manually verified 2026-12-15 (10 events; snapshot 16 rows, closure 2) |
| 3 consecutive scheduled EventBridge runs | ⏳ Pending — first due 2026-12-16 13:00 Sydney |
| Phase 4 Snowflake | 🟡 Code prepared (setup SQL, COPY loader, cross-adapter dbt, prod compile offline); trial **not** registered, nothing run live — deliberately after scheduled runs |
| Phase 5 real Salesforce CDC | ⚪ Dormant optional extension — adapter fixture-tested only; **no real Salesforce org is used**, simulator is the source (ADR-014) |
| MWAA Serverless | ⚪ Blocked in account; dormant design note in `docs/mwaa-serverless.md` |
