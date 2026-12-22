# AWS setup runbook — Phase 3 (S3 + MWAA Serverless + Lambda)

> **⚠️ Partly superseded (2026-12-22).** The MWAA Serverless sections (§4,
> §5, §6) and the manual Lambda zip upload (§3) below are **historical**:
> MWAA workflow creation failed with `SubscriptionRequiredException`
> (likely AWS Free account plan), and routine manual zip uploads were
> retired when Terraform adoption was applied on 2026-12-17.
>
> **Current path:** EventBridge Scheduler `salesforce-cdc-daily` 13:00
> Australia/Sydney → Lambda `salesforce-cdc-runner` → S3 bucket
> `angela-salesforce-cdc` (ADR-013); GitHub Actions `dbt-daily.yml` 13:37
> Sydney runs the Snowflake COPY loader + `dbt build --target prod`
> (ADR-016, pending deployment/secrets/first scheduled run) using the
> dedicated least-privilege OIDC role `salesforce-cdc-dbt-daily`
> (option A, `terraform/dbt_daily_role.tf`). AWS infrastructure is
> managed by Terraform (`terraform/`, remote S3 state); changes deploy
> through `.github/workflows/terraform-deploy.yml` (OIDC plan → apply
> behind the `production` approval gate, verified 2026-12-18) — do not
> upload Lambda zips by hand. Airflow DAGs are local Docker only.
> The 3-day scheduled-run acceptance closed at **1/3** (day 1 passed
> 2026-12-19; daily observation stopped by project decision 2026-12-21).
> Sections §0–§2 (budget guardrail, bucket, Lambda role) remain accurate
> as the original setup record.

Region: **ap-southeast-2 (Sydney)** everywhere. No NAT gateway, no
provisioned MWAA, no always-on compute. Do steps in order; record
actual names/ARNs and measured spend in `docs/mwaa-serverless.md`.

## 0. Before spending: credit + budget check

1. Billing and Cost Management → **Credits**: open each credit, check
   **Applicable Products** includes Amazon MWAA, Lambda and S3, and the
   expiry date. Promotional credit auto-applies only to eligible
   services; Marketplace/training/domain registration are excluded.
2. Billing → **Budgets** → create a monthly cost budget (e.g. US$5)
   with email alert at 80%/100%. This is the guardrail if anything
   is misconfigured (e.g. a NAT gateway created by accident).

## 1. S3 bucket

Console → S3 → Create bucket:
- Name: globally unique, e.g. `salesforce-cdc-<account-suffix>`
- Region: Asia Pacific (Sydney) ap-southeast-2
- **Block all public access: ON** (all four checkboxes)
- Bucket Versioning: **Enable**
- Default encryption: SSE-S3 (AES-256)
- Object Lock: off (immutability is enforced in code via conditional
  writes; Object Lock would complicate recovery drills)

Prefixes are created by code on first write:
`salesforce-cdc/{bootstrap,landing,state/simulator,state/checkpoints,state/locks,manifests}/`

Optional lifecycle rule (later): transition `landing/` to Glacier
Instant Retrieval after 90 days only if backfill restore is planned.

## 2. IAM — Lambda runner role (least privilege)

IAM → Roles → Create role → AWS service → Lambda.
Attach inline policy (replace `<bucket>`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "CdcPrefixObjects",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::<bucket>/salesforce-cdc/*"
    },
    {
      "Sid": "CdcPrefixList",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::<bucket>",
      "Condition": {"StringLike": {"s3:prefix": ["salesforce-cdc/*"]}}
    }
  ]
}
```

Plus managed policy `AWSLambdaBasicExecutionRole` (CloudWatch Logs).
No VPC attachment for the Lambda (that is what avoids NAT cost).

## 3. Lambda runner

Lambda → Create function → Author from scratch:
- Name: `salesforce-cdc-runner`, Runtime: Python 3.12, Architecture: arm64
- Execution role: the role from §2
- ~~Upload zip per `lambda/README.md` packaging steps~~ — superseded: Terraform/`source_code_hash` deploys the zip via CI (see header)
- Configuration → General: Memory 1024 MB, Timeout 15 min
- Environment variables: `STORAGE_BACKEND=s3`,
  `S3_RAW_BUCKET=<bucket>`, `CDC_PREFIX=salesforce-cdc`,
  `INITIAL_LOAD_CUTOFF=2026-06-01T00:00:00Z`,
  `SIMULATOR_DB_PATH=/tmp/simulator.db`
- Test event: `{"step": "daily", "logical_date": "2026-07-06"}` —
  verify objects appear under `salesforce-cdc/landing/...` and a
  manifest under `salesforce-cdc/manifests/...`.
- Note simulator state persistence caveat in `lambda/README.md`
  (sync SQLite to S3 around simulate) before relying on daily runs.

## 4. MWAA Serverless workflow (superseded — blocked in this account, see header)

Console → Amazon MWAA → Serverless workflows → Create workflow:
- Verify every item in `docs/mwaa-serverless.md` compatibility
  checklist **in this account** first (operator names, schedule,
  catchup, trigger rules, IAM).
- Workflow IAM role: allow only
  `lambda:InvokeFunction` on `salesforce-cdc-runner` (+ logs).
- Daily workflow: schedule `0 2 * * *` UTC, catchup on,
  max concurrent runs 1, task retries 2.
- Bootstrap workflow: manual trigger only.
- Do **not** attach a VPC / NAT gateway. If the console forces VPC
  selection, stop and reassess cost before proceeding.

## 5. Acceptance + cost verification (historical — acceptance closed at 1/3, see header)

- [ ] 3 consecutive **scheduled** daily runs land partitions + manifests
- [ ] Missed-day drill: pause one day, resume, verify catch-up with no
      duplicate event_keys (manifest counts vs checkpoint advance)
- [ ] Failed-task drill: lock released, downstream blocked by recon gate
- [ ] Billing → Cost Explorer: MWAA/Lambda/S3 actuals recorded in
      `docs/mwaa-serverless.md` cost log; credit applied as expected
- [ ] Snowflake trial gate recorded: register trial only after above

## 6. Teardown (if pausing the project)

Disable the EventBridge schedule → delete Lambda → empty and
delete bucket (versioned: delete all versions) → delete IAM roles →
confirm budget alert stays. Nothing here should bill while idle except
S3 storage (cents at this volume).
