# Phase 6 — Terraform Adoption for AWS Infrastructure

**Status:** Historical 2026-12-17 plan was followed by project-reported completed Terraform adoption, remote-state migration and CI plan/apply, with production approval verified 2026-12-18. Preserve actual evidence in the repository. ADR-016 AWS data-access role: option A selected by owner 2026-12-22; Terraform `terraform/dbt_daily_role.tf` applied 2026-12-22 (role `salesforce-cdc-dbt-daily` live).

**Entry gate:** `docs/architecture.md` §16 / ADR-015 accepted (2026-12-17).

**Goal:** Adopt existing AWS infrastructure into Terraform without recreating the S3 pipeline bucket, Lambda function, or EventBridge Scheduler schedule. Make Terraform the deployment authority for the AWS infrastructure layer and establish a traceable Git commit → ZIP artifact → Lambda deployment process.

## Why this phase exists

On 2026-12-16, the first scheduled EventBridge run failed with `ValueError: Invalid isoformat string: '2026-12-16T02:00:00Z'`. The timestamp-normalization fix was present in GitHub but absent from the manually uploaded Lambda ZIP. A manual re-upload resolved the incident. Terraform adoption addresses this deployment drift, although automatic Git-to-Lambda consistency will require a controlled build/deployment process; Terraform alone does not detect unbuilt Git changes.

## Scope

**In scope:** Existing S3 pipeline bucket and its versioning/encryption/public-access configuration, Lambda function configuration and code package, EventBridge Scheduler schedule, IAM roles and policies defined in `terraform/main.tf`, and a separate S3 backend bucket for Terraform state.

Also under ADR-016, **owner decision 2026-12-22: option A selected**. It creates a least-privilege IAM role for the
GitHub Actions `dbt-daily` workflow, OIDC trust locked to this repo's main
branch, policy limited to `s3:ListBucket`/`GetObject`/`PutObject` on the
`salesforce-cdc/` prefix of `angela-salesforce-cdc`. Its ARN is stored as
the `AWS_DBT_ROLE_ARN` GitHub Secret. The existing Terraform CI role is not
reused for data access (its policy is locked to Terraform-managed ARNs).

**Out of scope:** Snowflake objects (`snowflake/01_setup.sql`, layer 3), dbt models (layer 4), Airflow/MWAA (ADR-013, local Docker only), real Salesforce org (ADR-014, dormant), and account-level foundations (VPC/account plan).

## 6.1 Prerequisites and baseline evidence

1. Install **Terraform >= 1.10** for S3 native state locking. Record `terraform version` and the AWS provider version/lockfile used. Do not upgrade the provider casually during adoption.
2. Configure AWS credentials for the account containing S3 bucket `angela-salesforce-cdc` and Lambda `salesforce-cdc-runner` in `ap-southeast-2`. Run `aws sts get-caller-identity` and verify the account ID against the actual resources. **Wrong account = stop.**
3. Capture a read-only baseline of the existing bucket security settings, Lambda configuration (including environment variables, runtime, timeout, handler, role and deployed code hash), Scheduler expression/time zone/target/retry settings, and relevant IAM role/policy attachments. Redact secrets from evidence.
4. Build `salesforce-cdc-runner.zip` from the current intended Git revision using the repository's documented packaging process. Verify the archive structure and dependencies. Ensure `lambda_zip_path` points to this actual ZIP before planning.
5. Record `git rev-parse HEAD` and the ZIP's SHA-256 (e.g. `sha256sum salesforce-cdc-runner.zip`, or `Get-FileHash` on PowerShell). Keep both in deployment evidence. A Git SHA alone does not prove the ZIP was built from that commit; use a clean worktree or explicitly document any uncommitted changes.
6. Avoid the 13:00 Sydney scheduled-run window on acceptance days 2026-12-17/18/19. Record the planned change window and the latest known-good scheduled execution.
7. Confirm `.gitignore` excludes `terraform.tfstate*`, `.terraform/`, sensitive `*.tfvars`, plan binaries, and ZIPs if they are intentionally untracked. Do not commit secrets or state. Check existing Git history for accidental inclusion before proceeding.

**Evidence:** AWS identity, resource baseline, Terraform/provider versions, Git SHA, ZIP SHA-256, and change window.

## 6.2 Initialize and run static checks

```bash
cd terraform
terraform init
terraform fmt -check
terraform validate
```

All commands must succeed before planning. If formatting fails, run `terraform fmt`, inspect the diff, and recheck. Confirm the provider lockfile is retained in Git, while local state and secrets are not.

**Evidence:** Command results and any reviewed formatting changes.

## 6.3 Review the first plan (mandatory gate)

```bash
terraform plan -out=adoption.tfplan
terraform show -no-color adoption.tfplan
```

**Review criteria:**

- Every intended import maps to the correct existing AWS object and exactly one Terraform resource address. Confirm that already-existing resources are not inadvertently planned as creates.
- The pipeline S3 bucket, Lambda function, and Scheduler schedule must show **no destroy or replacement** (`-/+`, `destroy`, or replacement). **Stop if any appear.** Never use `-target` or `-replace` to bypass this gate.
- New resource creation is limited to the explicitly reviewed Terraform-defined Scheduler execution role (`salesforce-cdc-scheduler-role`) and its invoke policy/attachments, if they do not already exist. Unexpected creates require investigation.
- Review **all in-place updates**, not merely their action type. Compare Lambda environment variables, handler/runtime/timeout/memory/role; Scheduler schedule expression, time zone, target, input, retry and DLQ settings; S3 encryption/versioning/public access; IAM trust and permissions against the baseline. Stop on unexpected behavior or permission changes.
- A Lambda code update is permitted only when the ZIP was rebuilt and its hash recorded in 6.1. Confirm `source_code_hash` uses the actual ZIP (typically `filebase64sha256(...)`).
- Import-only and no-op entries are acceptable. Any unexpected diff must be reconciled in `.tf` and replanned before apply.
- Treat the plan file as potentially sensitive. Store it locally with restricted access, do not commit it, and paste only a **redacted text summary** of reviewed actions into the PR/commit evidence.

Apply the **saved, reviewed plan** rather than generating an unreviewed plan at apply time. If code, credentials, ZIP, or remote resources change after review, discard the plan and review a new one.

**Evidence:** Redacted action summary, reviewed diffs, Git SHA and ZIP hash, and explicit approval to proceed.

## 6.4 Apply, verify adoption, and clean up imports

1. Outside the scheduled-run window, run `terraform apply adoption.tfplan` using the verified account. Do not apply if the reviewed plan is stale or conditions have changed.
2. Run `terraform plan`. It must show **no changes** once the intended configuration is applied. Investigate any remaining diff before proceeding.
3. Remove the completed import blocks from `terraform/main.tf` as this project's chosen cleanup convention, commit that change, and rerun `terraform plan`. It must remain clean. (Terraform also permits retaining import blocks as historical documentation.)
4. Confirm the Scheduler now targets `salesforce-cdc-scheduler-role` and that the role has the required Lambda invoke permission. Keep the old console-generated role until a real Scheduler-triggered execution succeeds. Then delete it only after verifying no other service uses it. If the old role remains temporarily, record the reason and cleanup date.
5. Smoke-test Lambda using the repository's existing daily invocation payload for a **safe test logical date**. Confirm successful CloudWatch execution, expected S3 landing objects, and idempotent rerun behavior. Do not assume arbitrary dates are harmless without checking the pipeline's write semantics.
6. Verify the next genuine 13:00 Sydney Scheduler run succeeds. A manual Lambda invoke alone does not prove Scheduler role/target configuration is correct.

**Evidence:** Apply output, clean plans, Scheduler role check, Lambda/S3/CloudWatch results, and next scheduled-run outcome.

## 6.5 Prove hash-based Lambda code deployment

This verifies the specific 2026-12-16 failure mode is addressed through the controlled deployment path.

1. Make a harmless, identifiable log-line change in `lambda/runner.py` and record its Git revision or clearly document the temporary test diff.
2. Rebuild the ZIP with the same packaging process and record its SHA-256.
3. Run `terraform plan`. Expect an **in-place Lambda code update** driven by `source_code_hash`, with no unrelated changes. Review and save the plan.
4. Apply the reviewed plan, invoke Lambda safely, and confirm the new log line in CloudWatch.
5. Revert the test change, rebuild the ZIP, review and apply the reversal, then confirm `terraform plan` is clean.
6. Record the final Git SHA, ZIP hash, and successful CloudWatch evidence. Confirm the deployed Lambda code hash matches the intended artifact using AWS Lambda's reported code SHA-256 where applicable (not the hexadecimal `sha256sum` string directly; the Lambda value is Base64-encoded).

**Deployment rule after acceptance:** Build the ZIP from the intended Git revision, review Terraform plan, then apply. **No routine console ZIP uploads.** Emergency console changes require a documented follow-up reconciliation with Terraform. Terraform does not automatically rebuild the ZIP or trigger an apply when Git changes.

**Evidence:** Before/after plans, build hashes, CloudWatch log line, reversal, and final clean plan.

## 6.6 Remote state backend (S3 native locking)

Local state is vulnerable to loss and does not safely support multiple operators. Use a **separate S3 state bucket** with versioning, encryption, public-access blocking, restricted IAM access, and Terraform's native `use_lockfile = true` locking. **No DynamoDB lock table is needed** with Terraform >= 1.10.

1. Bootstrap the state bucket outside the pipeline Terraform configuration (manually or with a separate bootstrap module). Choose a globally unique name distinct from `angela-salesforce-cdc`. Enable versioning, encryption, block public access, and limit access to authorized Terraform operators. Do not configure the state bucket as a resource managed by the same state it stores.
2. Ensure the Terraform identity has appropriate S3 permissions for the state key and its `.tflock` object, including lock-file deletion. Do not grant unnecessary delete access to the state object itself. Treat state and local backups as sensitive.
3. Configure the S3 backend using the **actual bootstrap bucket name**, for example:

```hcl
terraform {
  backend "s3" {
    bucket       = "REPLACE_WITH_UNIQUE_STATE_BUCKET"
    key          = "salesforce-cdc/terraform.tfstate"
    region       = "ap-southeast-2"
    encrypt      = true
    use_lockfile = true
  }
}
```

4. Make a protected backup of local state before migration. Run `terraform init -migrate-state` and confirm successful migration.
5. Run `terraform state list` and `terraform plan` against the remote backend. Confirm the expected resources are present and the plan is clean. Verify the state object exists in the state bucket and the backend can acquire/release its lock. Never use `-lock=false` as a routine workaround.
6. Keep the local backup only until remote migration and a subsequent safe operation have been verified; then securely remove unneeded local copies. Never commit state or plan binaries. Use S3 version history for recovery, with controlled access and documented restore steps.

**Evidence:** Sanitized backend configuration, migration result, state inventory, clean remote plan, and S3 versioning/security checks.

## 6.7 CI Terraform deployment (implemented 2026-12-17)

Implemented as `.github/workflows/terraform-deploy.yml` (the earlier
`docs/ci-workflow-proposal.md` proposal was deleted once built):

- Pushes to `main` touching `terraform/`, `lambda/`, `dags/`,
  `ingestion/`, `bootstrap/` or `salesforce_simulator/` trigger a
  plan job, then an apply job behind the `production` environment's
  Required reviewers — pushes do not auto-apply.
- GitHub Actions authenticates to AWS via OIDC (immutable-ID `sub`
  form) assuming the least-privilege role
  `github-actions-salesforce-cdc`; no long-lived AWS keys.
- CI builds the Lambda ZIP from the checked-out commit and
  plan/applies that exact artifact; routine manual zip uploads are
  retired.
- Plan + apply verified green 2026-12-17; the production approval
  gate was confirmed working on 2026-12-18 (run waited for approval,
  apply completed). Plain CI (`.github/workflows/main.yml`) still
  runs ruff + pytest only and does not run dbt.

**Acceptance for 6.7:** ✅ Implemented and verified as above.

## Acceptance criteria

- [ ] AWS account, region, existing resource baseline, Terraform/provider versions, Git SHA and ZIP SHA-256 recorded.
- [x] First plan reviewed; imports match existing resources; no destroy/recreate of pipeline bucket, Lambda, or schedule; all in-place changes reviewed; redacted evidence saved.
- [x] First apply succeeds without protected-resource recreation; immediate plan is clean.
- [x] Import blocks removed and committed; plan remains clean.
- [x] New Scheduler role verified; next genuine scheduled 13:00 Sydney run succeeds; old role removed only when safe.
- [x] Manual safe daily invoke succeeds with expected S3 landing and CloudWatch logs.
- [x] Hash-update proof passes: change → rebuild → plan → apply → new log visible → revert/rebuild/apply → clean plan.
- [x] Remote state migrated to separate S3 bucket with native locking, versioning, encryption and restricted access; remote plan is clean.
- [x] No state, credentials, sensitive plans or secrets committed to Git.
- [x] README and `docs/architecture.md` accurately record the Terraform apply date, adoption evidence, and retirement of routine manual ZIP uploads.
- [x] CI Terraform deployment implemented (§6.7); approval gate verified 2026-12-18.
- [ ] `dbt-daily` workflow assumes the option A role via OIDC and can list/read
      manifests and write the load checkpoint; no long-lived AWS keys.

## Risks and rollback

- **Plan proposes destroy/recreate:** Stop. Correct configuration to match the live resources and replan. No apply means resources remain untouched.
- **Unexpected in-place change:** Stop and compare against the captured baseline, especially IAM, Lambda environment and Scheduler target/retry settings. Do not assume in-place means harmless.
- **Partial apply / IAM propagation:** Inspect the resulting AWS state and run a fresh plan. Resolve dependencies before another reviewed apply. Do not blindly rerun a stale saved plan.
- **Scheduler role swap fails:** Keep the old execution role available until a real scheduled run succeeds. In an incident, temporarily restore the known-good role/target if needed, then reconcile Terraform configuration/state before the next normal apply.
- **Wrong account:** Mandatory `aws sts get-caller-identity` check; stop before plan/apply.
- **Local state loss before migration:** Running AWS resources remain intact, but management metadata may need recovery through imports. Protect local state until remote migration is confirmed.
- **Remote state issue:** Use restricted-access S3 version history and documented recovery. Do not delete locks without first confirming no active Terraform operation owns them.
- **Code/package drift:** Preserve the last known-good ZIP and Git revision; redeploy via reviewed Terraform plan/apply. A console hotfix is emergency-only and must be reconciled afterward.
- **Acceptance-window interference:** No first apply near the 13:00 Sydney run on 2026-12-17/18/19.

## Cost note

Terraform Community Edition CLI is free. Existing S3, Lambda and Scheduler charges remain governed by AWS usage, not by Terraform management. The separate S3 state bucket and its lockfile introduce small usage-based S3 storage/request charges; no DynamoDB table, NAT, MWAA or paid Terraform plan is required. Actual charges depend on region, request volume and retained state versions.

## Deliverables

- Reviewed/redacted first-plan evidence and apply evidence.
- Existing-resource baseline and final clean plans.
- Git SHA / ZIP SHA-256 deployment record and hash-update proof logs.
- Scheduler and S3 smoke-test evidence, including the next genuine scheduled run.
- Remote-state migration and security verification.
- Updated README / architecture status.
- `.github/workflows/terraform-deploy.yml` (§6.7, implemented).

## Working rules

- Architecture baseline: `docs/architecture.md` §16 / ADR-015 (2026-12-17). Update architecture first if an implementation decision conflicts.
- **Plan → review → apply** every time. Stop-if-destroy is absolute for the pipeline bucket, Lambda and schedule.
- AWS credentials remain local to the owner or use OIDC in approved CI. Never put credentials, state, or sensitive plan files in Git.
- Make small, evidence-backed commits after each completed stage. Keep generated ZIPs and sensitive logs out of commits unless explicitly reviewed and safe.
- Terraform adoption is reported complete; preserve the actual 6.4 evidence and distinguish historical instructions from new ADR-016 IAM work. Do not claim remote state or hash-based deployment is complete until 6.6 or 6.5 respectively passes.

## References

- HashiCorp S3 backend and native state locking: https://developer.hashicorp.com/terraform/language/backend/s3
- HashiCorp importing existing resources: https://developer.hashicorp.com/terraform/language/import/single-resource
- HashiCorp `filebase64sha256`: https://developer.hashicorp.com/terraform/language/functions/filebase64sha256
