# Terraform — Salesforce CDC AWS infrastructure

IaC for the AWS resources of the Salesforce CDC pipeline
(ap-southeast-2). The resources were first created manually in the
console on 2026-12-15; this module adopts them via `import` blocks
so nothing is recreated.

| Resource | Name |
|---|---|
| S3 bucket (versioning, SSE-S3, block public) | `angela-salesforce-cdc` |
| Lambda runner (python3.12 arm64, 1024 MB, 900 s, no VPC) | `salesforce-cdc-runner` |
| Lambda IAM role (+ `salesforce-cdc-s3` inline policy) | `salesforce-cdc-lambda-role` |
| EventBridge Scheduler daily schedule (13:00 Australia/Sydney) | `salesforce-cdc-daily` |
| Scheduler IAM role | `salesforce-cdc-scheduler-role` |

EventBridge Scheduler is the fallback trigger while MWAA Serverless
is blocked by the AWS account plan; it invokes the same idempotent
Lambda `daily` step the Airflow DAG would.

## ⚠️ Do not apply until the plan is reviewed

The first `terraform plan` must show **imports and in-place updates
only** — no destroy/recreate of the bucket, Lambda, or schedule.
If the plan wants to replace anything, stop and fix the config to
match reality first.

## Workflow

```bash
cd terraform
terraform init
terraform fmt -check
terraform validate
terraform plan      # review carefully (see warning above)
terraform apply     # only after plan review
```

Prerequisites: AWS credentials for the account (console-created
resources live there), Terraform >= 1.5, and the Lambda zip at
`../salesforce-cdc-runner.zip` (variable `lambda_zip_path`).
`source_code_hash` is guarded with `fileexists`, so validate/plan
work before the zip is built, but apply needs the real package.

Notes on first adoption:

- The console created the Scheduler execution role with a generated
  name. This module defines `salesforce-cdc-scheduler-role` instead;
  the first apply creates that role and updates the schedule target
  to use it (in-place). The old console role can then be deleted
  manually in IAM.
- After the first successful apply, the `import` blocks in
  `main.tf` can be deleted.
- Never commit `terraform.tfstate*` or `*.tfvars` with secrets.

## State backend bootstrap

State is local for now. Moving to an S3 backend needs a state bucket
+ DynamoDB lock table that exist before `terraform init` can use
them (chicken-and-egg): create those two manually or with a separate
bootstrap module, uncomment the `backend "s3"` block in `main.tf`,
then `terraform init -migrate-state`.
