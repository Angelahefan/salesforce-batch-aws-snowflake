# Snowflake trial runbook (Phase 4)

Status: code ready, **no account registered yet**. Cloud scheduler today is
EventBridge Scheduler → Lambda `salesforce-cdc-runner` (daily 13:00 Sydney);
MWAA Serverless is blocked by the AWS account plan, so Airflow runs locally
via Docker Compose only. The dbt step is **not** in the Lambda zip (size);
dbt runs from a workstation or CI against the prod target.

## 1. When to register (entry gate)

Register the trial only after **three consecutive scheduled S3 runs** land
correct partitions + manifests (Phase 3 acceptance). The trial clock starts
at registration, so registering early burns credit window while S3 history
is still accumulating. Backfill is cheap: every landed manifest since day
one can be COPY-loaded in one session.

Before registering, confirm whether an existing trial account already
exists — a second registration on the same email may not get trial credit.

## 2. Registration choices

- Cloud: **AWS** (same cloud as the S3 landing bucket; storage integration
  assumes an IAM role, no cross-cloud egress).
- Region: **Asia Pacific (Sydney) ap-southeast-2** — same region as bucket
  `angela-salesforce-cdc`, so COPY reads stay in-region.
- Edition: **Standard** is enough (no Enterprise-only features used;
  masking policies are out of scope). Check current trial terms/credit at
  registration rather than assuming a fixed offer (ADR-005).
- Record at registration: account identifier, region, trial start/end,
  credit amount, admin user. Never commit passwords/keys; use env vars
  `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`.

## 3. Setup order

1. AWS: create IAM role for Snowflake (e.g. `salesforce-cdc-snowflake-role`)
   with read-only policy on `arn:aws:s3:::angela-salesforce-cdc/salesforce-cdc/*`
   (+ `s3:ListBucket` with prefix condition). Trust policy is completed in
   step 3.
2. Snowflake worksheet (ACCOUNTADMIN): replace `<SNOWFLAKE_S3_ROLE_ARN>` in
   `snowflake/01_setup.sql` and run it. Creates X-Small warehouse
   (auto-suspend 60s), resource monitor (10 credits/month, suspend at 90%),
   database/schemas RAW/BRONZE/SILVER/GOLD/OPS, loader/transformer/reader
   roles, storage integration, external stage, RAW + OPS tables.
3. `DESC INTEGRATION SALESFORCE_CDC_S3_INTEGRATION;` → copy
   `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` into the AWS IAM
   role trust policy. Verify: `LIST @SALESFORCE_ANALYTICS_DB.RAW.SALESFORCE_CDC_STAGE;`
4. Create loader + dbt users outside Git, grant `SALESFORCE_LOADER` /
   `SALESFORCE_TRANSFORMER`, set env vars locally.
5. Dry-run the loader against S3 manifests (no Snowflake connection):
   `STORAGE_BACKEND=s3 S3_RAW_BUCKET=angela-salesforce-cdc python -m ingestion.snowflake_loader --dry-run`
6. Backfill: `python -m ingestion.snowflake_loader` — snapshot manifest
   first, then CDC batches in run-date order. Idempotent by
   `OPS.BATCH_LOADS`; rerunning skips loaded batches.
7. dbt: `cd dbt && dbt build --target prod && dbt docs generate --target prod`
   (role `SALESFORCE_TRANSFORMER`, warehouse `SALESFORCE_COMPUTE_XSMALL`).
8. Reconcile vs DuckDB: distinct event keys, current active/deleted counts,
   SCD2 boundaries for the deleted-contact scenario, Gold totals. Record
   credits used (`SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY`).

## 4. Daily operation (post-backfill)

EventBridge → Lambda lands the day's CDC batch + manifest to S3 (unchanged).
Snowflake load + dbt is a deliberate manual/CI step during the trial:
loader (skip-if-loaded) → `dbt build --target prod` → check
`OPS.RUN_RECONCILIATION`. Do not advance any checkpoint by hand; the loader
advances the S3 load checkpoint only after COPY + OPS commit.

## 5. Cost guardrails

- X-Small only; auto-suspend 60s; resource monitor suspends at 90% of
  10 credits/month. No other warehouses.
- Batch dbt runs (full rebuild is seconds at this volume); avoid leaving
  worksheets/queries polling.
- Check credit balance weekly during the trial; log spend in the Phase 4
  acceptance notes.

## 6. Teardown / trial end

- Export Gold counts + screenshots for the portfolio before expiry.
- `ALTER WAREHOUSE SALESFORCE_COMPUTE_XSMALL SUSPEND;` and disable any
  scheduled tasks (none created by default).
- S3 landing/manifests/checkpoints stay intact, so a future account can
  re-run setup + loader + dbt and reproduce RAW/Gold exactly.
- If converting to paid: re-check edition/region pricing first; expected
  steady-state cost at this volume is a few dollars/month on X-Small.
