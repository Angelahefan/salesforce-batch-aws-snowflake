# Salesforce CDC Pipeline — Detailed Implementation Plan


**Status (2026-12-22):** Phases 0-2 complete; Phase 3 cloud landing runs daily
(EventBridge Scheduler -> Lambda -> S3, ADR-013); Phase 4 Snowflake/dbt ran
live manually on 2026-12-16 (PASS=68); Phase 5 adapter dormant (ADR-014);
Phase 6 Terraform adoption and CI deployment complete. Daily COPY + dbt
scheduling is added by ADR-016 (GitHub Actions `dbt-daily.yml`, approved and deployed 2026-12-22; manual dispatch PASS=69 verified, genuine scheduled run pending).
**Architecture:** [`../architecture.md`](../architecture.md)  
**Scope:** Initial load `SystemModstamp >= 2026-06-01T00:00:00Z` plus related parents; CDC thereafter.  
**Execution order:** Phase 0 → 1 → 2 → 3 → 4 → 6; Phase 5 is an optional independent extension. Terraform adoption is reported complete; ADR-016 data role: option A selected 2026-12-22; Terraform apply and secrets done 2026-12-22; manual dispatch PASS=69 verified, genuine scheduled run pending.

| Phase | Main outcome | Gate |
|---|---|---|
| [0](phase-0-repo-baseline.md) | Repository audit and reproducible baseline | Audit + clean clone |
| [1](phase-1-simulator-cdc-bootstrap.md) | Simulator, initial snapshot, local CDC | Determinism + recovery tests |
| [2](phase-2-dbt-duckdb.md) | Local Bronze/Silver/Gold | dbt build and SCD2 tests |
| [3](phase-3-s3-airflow-mwaa.md) | S3 landing + scheduling (EventBridge/Lambda; Airflow local only) | Scheduled landing runs + recovery drills |
| [4](phase-4-snowflake.md) | Snowflake RAW + dbt + Gold, daily COPY + dbt via GitHub Actions (ADR-016) | Reconciled cloud build + scheduled daily run + cost log |
| [5](phase-5-salesforce-cdc-adapter.md) | Real Salesforce adapter (optional) | UI-to-Gold trace + replay recovery |
| [6](phase-6-terraform-adoption.md) | Terraform adoption for AWS infrastructure (ADR-015) | Plan imports/in-place only + hash-update proof + remote state |

Also follow [cross-cutting standards](cross-cutting.md) in every phase.

## Key dependency rules
- Historical entry rule: Snowflake was originally gated on Phase 3; it is already live, so do not reopen the old gate.
- Snapshot is a current-state baseline, not historical CDC; do not fabricate SCD2 history since June.
- CDC must be durably captured before a real Salesforce snapshot starts; overlap reconciliation is required.
- Cloud scheduling is split by half: EventBridge Scheduler triggers the
  Lambda landing at 13:00 Australia/Sydney (ADR-013); GitHub Actions
  `dbt-daily.yml` runs COPY + `dbt build --target prod` at 13:37
  Australia/Sydney (ADR-016). Airflow DAGs are local-Docker only; MWAA is
  unavailable on this account and is not part of the cloud chain.
- Every new change ends with relevant tests, evidence, and a Git commit. Historical three-run Scheduler acceptance was closed at 1/3 on 2026-12-21; the new gate is one genuine scheduled 13:37 COPY + dbt run.


### Remaining daily automation tasks
- [ ] Simple expected-manifest check before COPY; fail immediately if any of the day's four object manifests is missing (simulator always emits all four; no zero-change exception).
- [x] Configure one timezone-aware 13:37 Sydney GitHub schedule, manual dispatch, Snowflake secrets and option A OIDC data-access role (done 2026-12-22; manual dispatch PASS=69). Do not use a reviewer-gated production environment.
- [ ] Keep existing `OPS.BATCH_LOADS`; full loader transaction redesign is optional. Perform at least a repeat-load smoke test and document crash-after-COPY risk.
- [ ] Manual end-to-end smoke run: expected PASS=69, `dim_account.customer_segment`, `SNOWFLAKE_USER` exact `login_name`; then one genuine scheduled run.
