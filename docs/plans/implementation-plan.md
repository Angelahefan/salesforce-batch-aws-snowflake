# Salesforce CDC Pipeline — Detailed Implementation Plan

**Architecture:** [`../architecture.md`](../architecture.md)  
**Scope:** Initial load `SystemModstamp >= 2026-06-01T00:00:00Z` plus related parents; CDC thereafter.  
**Execution order:** Phase 0 → 1 → 2 → 3 → 4 → optional 5.

| Phase | Main outcome | Gate |
|---|---|---|
| [0](phase-0-repo-baseline.md) | Repository audit and reproducible baseline | Audit + clean clone |
| [1](phase-1-simulator-cdc-bootstrap.md) | Simulator, initial snapshot, local CDC | Determinism + recovery tests |
| [2](phase-2-dbt-duckdb.md) | Local Bronze/Silver/Gold | dbt build and SCD2 tests |
| [3](phase-3-s3-airflow-mwaa.md) | S3 + Airflow + CI | 3 scheduled runs + recovery drills |
| [4](phase-4-snowflake.md) | Snowflake RAW + dbt + Gold | Reconciled cloud build + cost log |
| [5](phase-5-salesforce-cdc-adapter.md) | Real Salesforce adapter (optional) | UI-to-Gold trace + replay recovery |

Also follow [cross-cutting standards](cross-cutting.md) in every phase.

## Key dependency rules
- Do not register Snowflake until Phase 3 is accepted.
- Snapshot is a current-state baseline, not historical CDC; do not fabricate SCD2 history since June.
- CDC must be durably captured before a real Salesforce snapshot starts; overlap reconciliation is required.
- Airflow orchestrates; GitHub Actions runs CI only. Cloud Airflow and runner choice is subject to actual compatibility and cost validation.
- Every phase ends with passing acceptance checks, evidence, and a Git commit.
