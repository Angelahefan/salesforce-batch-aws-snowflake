# MWAA Serverless workflow draft + compatibility checklist

Status: DORMANT (2026-12-15) — workflow creation in the account failed with
`SubscriptionRequiredException`, most likely an AWS Free account plan
restriction (Sydney ap-southeast-2 is a supported region; MWAA has no free
tier). Cloud scheduling moved to EventBridge Scheduler → Lambda
(architecture ADR-013); Airflow DAGs run locally via Docker Compose only.
This document is retained as the design note if the account later moves to
a Paid plan. Checklist below was not completed in-account.

## Design (lowest cost, no NAT)

- MWAA Serverless tasks perform **AWS-internal orchestration only**.
  They have no internet access by default; attaching a VPC with a NAT
  gateway (~US$43/month Sydney) is explicitly rejected.
- Each task invokes the Lambda runner (`lambda/runner.py`, outside any
  VPC) with `{"step": ..., "logical_date": "{{ ds }}"}`. Lambda reaches
  S3 on the AWS network and (Phase 4/5) Snowflake/Salesforce over the
  public internet. Snowflake COPY pulls Parquet from S3.
- Billing: per task-hour (~US$0.088/h, 1-minute minimum/task). Daily DAG
  ≈ 10 tasks × ~2 min ≈ US$1/month at this volume — **measure actual
  spend; do not assert a fixed total** (plan §3.5).
- Fallback if compatibility blocks: local Docker Airflow (portfolio) or
  budgeted self-hosted instance; document always-on cost then.

## Workflow definition draft (daily)

```yaml
# Draft shape only — translate to the exact MWAA Serverless workflow
# definition format shown in the console at creation time.
name: salesforce_cdc_daily
schedule: "0 2 * * *"          # daily 02:00 UTC, logical dates
catchup: true                  # missed days replay in order
max_active_runs: 1             # single writer
tasks:
  - id: acquire_source_lock
    operator: lambda_invoke    # verify operator name/support
    payload: {step: daily}     # or split steps below
  # Preferred split (one Lambda invoke per step, retries per task):
  # prepare -> simulate -> extract -> reconcile(gate) -> dbt -> publish
  # release_lock with trigger_rule=all_done
```

Bootstrap workflow: same shape, `schedule: null` (manual), step
`bootstrap`, then daily workflow enabled only after validation passes.

## Operator compatibility checklist (verify in account)

- [ ] MWAA Serverless available in ap-southeast-2 for this account
- [ ] Lambda invoke operator supported (name, sync/async, payload limits)
- [ ] Schedule/cron + logical date templating (`{{ ds }}` equivalent)
- [ ] Catchup / backfill semantics for missed days
- [ ] max_active_runs / concurrency = 1 enforcement
- [ ] Task retries + retry delay; retry of Lambda invoke is safe
      (steps are idempotent: deterministic batch_id, CAS checkpoint)
- [ ] trigger_rule=all_done equivalent for lock release on failure
- [ ] Task dependencies block downstream on gate failure (all_success)
- [ ] IAM role for workflow: lambda:InvokeFunction on runner only
- [ ] Logs visible per task; failure alert route (SNS/email) + cost
- [ ] Pricing confirmed on pricing page for ap-southeast-2 task-hour
- [ ] Three **scheduled** runs land correct partitions/manifests
      (manual triggers do not satisfy acceptance)

## Cost log (fill during Phase 3 cloud runs)

| Date | Tasks | Task-minutes | MWAA $ | Lambda $ | S3 $ | Notes |
|------|-------|--------------|--------|----------|------|-------|
