# Snowflake trial runbook (Phase 4)

> **⚠️ Partly superseded (2026-12-22).** The pre-registration status,
> entry gate (§1) and manual/CI daily operation (§4) below are
> **historical**: the trial was registered on 2026-12-15 (expires about
> 2027-01-14), `snowflake/01_setup.sql` has been run, stage LIST + COPY
> were verified 2026-12-15, and `dbt build --target prod` passed
> PASS=68 with reconciliation on 2026-12-16 (historical, before
> `customer_segment`; expected PASS=69 on the next run). The 3-day
> scheduled-run gate closed at **1/3** and daily observation stopped
> on 2026-12-21 — it no longer gates anything.
>
> **Current path:** EventBridge → Lambda lands CDC to S3 at 13:00
> Sydney; GitHub Actions `dbt-daily.yml` at 13:37 Sydney (ADR-016,
> pending deployment/secrets/first scheduled run) checks the day's
> four completed manifests, runs `python -m ingestion.snowflake_loader`
> (COPY into RAW, idempotent via `OPS.BATCH_LOADS`), then
> `dbt build --target prod`. Secrets are **repository-level**
> (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`,
> `AWS_DBT_ROLE_ARN`) — never in the reviewer-gated `production`
> environment. `SNOWFLAKE_USER` must be the exact `login_name`, and
> because one secret serves both steps, that user must hold **both**
> `SALESFORCE_LOADER` and `SALESFORCE_TRANSFORMER` grants (the setup
> SQL grants roles to SYSADMIN; grant both to the runtime user, or
> split the secret). AWS access uses the dedicated OIDC role
> `salesforce-cdc-dbt-daily` (option A). §3 remains the setup record;
> §5–§6 guardrails/teardown still apply.


## 1. When to register (entry gate — historical, trial already registered)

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
4. Create the runtime user outside Git and grant it **both**
   `SALESFORCE_LOADER` and `SALESFORCE_TRANSFORMER` (one secret serves
   loader + dbt in `dbt-daily.yml`), or create two users and split the
   secrets. Set env vars locally.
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

## 4. Daily operation (superseded by ADR-016 `dbt-daily.yml` — see header)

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
