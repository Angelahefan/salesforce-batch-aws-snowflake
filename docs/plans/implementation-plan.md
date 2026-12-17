# Salesforce CDC Pipeline — Detailed Implementation Plan


**Status (2026-12-15):** Phases 0–2 complete and pushed; Phase 3 code complete, Lambda cloud-verified manually, EventBridge schedule created (3 scheduled runs pending from 2026-12-16); Phase 4 code prepared, Snowflake trial not yet registered; Phase 5 adapter dormant optional extension (simulator is the source, architecture ADR-014). Cloud scheduler is EventBridge → Lambda, not MWAA (ADR-013).
**Architecture:** [`../architecture.md`](../architecture.md)  
**Scope:** Initial load `SystemModstamp >= 2026-06-01T00:00:00Z` plus related parents; CDC thereafter.  
**Execution order:** Phase 0 → 1 → 2 → 3 → 4 → optional 5 → 6 (Terraform adoption, ADR-015, added 2026-12-17).

| Phase | Main outcome | Gate |
|---|---|---|
| [0](phase-0-repo-baseline.md) | Repository audit and reproducible baseline | Audit + clean clone |
| [1](phase-1-simulator-cdc-bootstrap.md) | Simulator, initial snapshot, local CDC | Determinism + recovery tests |
| [2](phase-2-dbt-duckdb.md) | Local Bronze/Silver/Gold | dbt build and SCD2 tests |
| [3](phase-3-s3-airflow-mwaa.md) | S3 + Airflow + CI | 3 scheduled runs + recovery drills |
| [4](phase-4-snowflake.md) | Snowflake RAW + dbt + Gold | Reconciled cloud build + cost log |
| [5](phase-5-salesforce-cdc-adapter.md) | Real Salesforce adapter (optional) | UI-to-Gold trace + replay recovery |
| [6](phase-6-terraform-adoption.md) | Terraform adoption for AWS infrastructure (ADR-015) | Plan imports/in-place only + hash-update proof + remote state |

Also follow [cross-cutting standards](cross-cutting.md) in every phase.

## Key dependency rules
- Do not register Snowflake until Phase 3 is accepted.
- Snapshot is a current-state baseline, not historical CDC; do not fabricate SCD2 history since June.
- CDC must be durably captured before a real Salesforce snapshot starts; overlap reconciliation is required.
- Airflow orchestrates; GitHub Actions runs CI only. Cloud Airflow and runner choice is subject to actual compatibility and cost validation.
- Every phase ends with passing acceptance checks, evidence, and a Git commit.
