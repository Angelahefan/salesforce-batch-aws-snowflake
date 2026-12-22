# Salesforce CDC Analytics Pipeline — Architecture

**Current design:** 2026-12-22, incorporating ADR-013 through ADR-016.  
**Original baseline:** 2026-12-15, June-2026 scoped bootstrap and event-derived history.  
**Status:** Core simulator, local dbt, cloud landing and manual Snowflake/dbt have reported implementation evidence. The 13:37 daily downstream GitHub workflow was deployed 2026-12-22 and verified by manual dispatch (loader COPY + dbt PASS=69; `dim_account.customer_segment` Enterprise 1 / NULL 12); the first genuine scheduled run is pending the next day.  
**Document control:** Update this architecture before changing implementation decisions.

## 1. Purpose and scope

Build a portfolio-grade, daily-batch CRM change-data-capture analytics pipeline for **Account, Contact, Opportunity, and OpportunityLineItem**. The active source is a deterministic Salesforce-style **simulator**. A real Salesforce adapter is an optional future extension, not part of core completion.

The initial full load uses configurable `initial_load_cutoff=2026-06-01T00:00:00Z`: records created **or modified** since the cutoff, plus required parent/lookup rows. The snapshot is an observed baseline, **not** proof of complete historical changes since June. Incremental CDC builds current state (SCD1), event-derived history (SCD2) and Kimball-style Gold marts.

## 2. End-to-end architecture

### 2.1 Production daily chain

1. **13:00 Australia/Sydney:** AWS EventBridge Scheduler invokes the Lambda simulator/extractor.
2. **S3 landing:** Lambda persists immutable Parquet CDC batches, extraction state/checkpoints and existing completion manifests under `salesforce-cdc/`.
3. **13:37 Australia/Sydney:** `.github/workflows/dbt-daily.yml` is scheduled by GitHub Actions.
4. **Simple readiness:** Before loading, check that the day's four completed S3 manifests exist — one per object (Account, Contact, Opportunity, OpportunityLineItem). The simulator emits CREATE events for all four objects every day, so four manifests are guaranteed on a healthy landing and there is no zero-change exception: if any of the four is absent, fail immediately without running the loader or dbt. **No polling or five-minute wait.** (Manual `workflow_dispatch` skips readiness and loads whatever ready/unloaded manifests exist.)
5. **Snowflake load:** `python -m ingestion.snowflake_loader` loads ready/unloaded manifests via `COPY INTO` into `RAW.CDC_EVENTS` / `RAW.INITIAL_SNAPSHOT`, using existing `OPS.BATCH_LOADS`.
6. **dbt:** `dbt build --target prod --profiles-dir .` executes Bronze, Silver, Gold and tests. Queryable Gold marts support SQL/BI analysis.

GitHub scheduled jobs may start late or occasionally not run. `workflow_dispatch` remains available for manual reruns. The schedule is configured directly in Sydney time:

```yaml
on:
  schedule:
    - cron: '37 13 * * *'
      timezone: 'Australia/Sydney'
  workflow_dispatch:
```

### 2.2 Development and infrastructure boundaries

- **Airflow:** local Docker only, for DAG development and orchestration demonstrations; never a production dependency or scheduler.
- **DuckDB:** local model validation only. CI (`.github/workflows/main.yml`) runs ruff + pytest and does **not** run dbt.
- **Terraform:** manages AWS S3, Lambda, Scheduler, IAM and remote infrastructure state. It does not manage dbt models or Snowflake business objects.
- **GitHub Actions:** separate PR/push CI and scheduled production COPY/dbt workflow; Terraform CI deployment implemented, production approval gate verified 2026-12-18.
- **Snowflake:** warehouse for RAW, Bronze, Silver, Gold and existing operational reconciliation/load tables.
- **No additional cloud scheduler, new run-status table, redesigned CDC model or redesigned dbt models.**

## 3. Source and canonical CDC contract

### 3.1 Scenario simulator (active, ADR-014)

- Generate reproducible business entities and changes from run date and scenario configuration.
- Simulate Opportunity stage progression, amount corrections, Account changes, Contact departures/reactivations and related line items.
- Persist simulator state and recoverable emitted events consistently; rerunning a logical date must not invent different events.
- Canonical fields include `source`, `object_name`, `record_id`, `change_type` (`CREATE`, `UPDATE`, `DELETE`, `UNDELETE`), `commit_timestamp` UTC, `sequence_number`, `changed_fields`, `replay_id`, `event_key`, `payload`, `schema_version`.
- Simulator replay IDs are ordered within the simulated stream only. Event identity must not depend on arrival timestamp.
- For partial UPDATE, omitted means unchanged; explicit null clears a value. DELETE is a tombstone; UNDELETE restores active state according to payload semantics.

### 3.2 Optional real Salesforce adapter (Phase 5)

Use supported Salesforce APIs, permissions and CDC entities only after testing in a real org. Verify OpportunityLineItem CDC capability rather than assuming it. Pub/Sub replay tokens are opaque, not arithmetic counters. Real CDC requires continuous or sufficiently frequent capture, reconnect logic, retention handling and resnapshot on continuity loss; a once-daily simulator Lambda is **not** a continuous subscriber. Preserve the same downstream canonical envelope.

## 4. Initial full load and bootstrap

### 4.1 Scope (ADR-010)

Select records with `SystemModstamp >= initial_load_cutoff` where supported, including records created earlier but modified since cutoff. Fetch required parent/lookup rows even if older and label `scope_reason` as `CUTOFF` or `RELATIONSHIP_CLOSURE`. Parent closure supports joins but does not automatically enlarge the fact population. The default reporting population consists of qualifying Opportunities plus later qualifying/new Opportunities.

### 4.2 Capture and reconciliation (ADR-011)

For a real CDC bootstrap, durably capture CDC before starting a multi-object snapshot; persist snapshot IDs, observation times, source and scope metadata. Store snapshots separately in `RAW.INITIAL_SNAPSHOT`, never as fabricated CREATE events. Reconcile events overlapping the snapshot window before declaring a baseline complete. If exact consistency cannot be established, re-query changed IDs or resnapshot.

### 4.3 Historical truth (ADR-012)

The initial snapshot supplies an **as-observed baseline**. It cannot reconstruct unknown transitions between 2026-06-01 and first captured CDC. Mark `history_origin=INITIAL_SNAPSHOT` versus `CDC`, and preserve `history_complete_from`. Never backdate an invented SCD2 interval to CreatedDate, SystemModstamp or the cutoff.

## 5. Storage, extraction and loading

### 5.1 S3 layout

```text
s3://<bucket>/salesforce-cdc/bootstrap/snapshot_id=<id>/object=<object>/
s3://<bucket>/salesforce-cdc/landing/object=<object>/run_date=YYYY-MM-DD/batch_id=<id>/part-*.parquet
s3://<bucket>/salesforce-cdc/state/simulator/...
s3://<bucket>/salesforce-cdc/state/checkpoints/...
s3://<bucket>/salesforce-cdc/manifests/...
```

Use encryption, versioning, block-public-access and least-privilege IAM. Manifests contain the existing file keys, counts, checksums, event range, object and batch identity; publish them after data files are durable. Landing date need not equal source commit date.

### 5.2 Independent checkpoints (ADR-008)

The simulator/extractor advances its checkpoint only after durable S3 landing and manifest publication. Snowflake uses a **separate** load watermark/`OPS.BATCH_LOADS`; a failed warehouse load never rewinds the S3 extraction checkpoint. Stable event keys and Silver deduplication make logical replay possible.

### 5.3 RAW and loader

Use an S3 storage integration, external stage, Parquet file format and `COPY INTO` for append-only `RAW.CDC_EVENTS` and separate `RAW.INITIAL_SNAPSHOT`. Keep source payload in `VARIANT` and typed audit/identity metadata. COPY file tracking does not replace event-level deduplication.

**Current simplicity decision:** Retain the existing manifest-driven loader and `OPS.BATCH_LOADS`. Do not add `OPS.PIPELINE_RUNS` or a four-stage publication state machine. The loader connection must set `autocommit=False` so COPY + `OPS.BATCH_LOADS` + `OPS.RUN_RECONCILIATION` commit atomically. This fix was approved 2026-12-22 and ships as a loader patch **together with its regression test in the same change**; until that change is merged and CI is green, do not claim the atomicity or the test as already in `main`. Residual risk remains for a crash during COPY itself, governed by Snowflake statement atomicity and COPY load history; do not claim exactly-once guarantees beyond that.

## 6. dbt transformation layers

### 6.1 Bronze

Typed minimally transformed RAW views, validation of required envelope fields, schema version and change types, preserving source commit time separately from ingestion time.

### 6.2 Silver

Deduplicate by stable `event_key`; apply every distinct event in deterministic, source-aware order. Simulator ordering may use `(commit_timestamp, sequence_number, event_key)`; real Salesforce ordering needs adapter-specific proof. Apply partial patches, DELETE and UNDELETE. Seed from reconciled snapshot and preserve baseline provenance. Build `silver_<object>_current` (SCD1 with tombstones and active views) and `silver_<object>_history` (event-derived SCD2 with half-open `[valid_from, valid_to)` intervals). Silver models are full-rebuild tables on every dbt run (not incremental affected-key merges), so late arrivals are absorbed by recomputing each history from the ordered event log; volumes are small. dbt snapshots are supplementary audit only, not authoritative reconstruction of unseen CDC events.

### 6.3 Gold

Dimensions: `dim_account`, `dim_contact`, `dim_opportunity_stage`, `dim_date`. Facts: `fct_opportunity` (one row per current Opportunity), `fct_opportunity_line_item` (one row per line item). Aggregate: `agg_sales_pipeline`, with documented grain and currency rules. Gold dimensions are current-state only (one row per entity plus an UNKNOWN member, e.g. `dim_account` from `silver_account_current`); SCD2 history lives in Silver (`silver_<object>_history`) and Gold does not join historical dimension versions. Deleted members remain flagged via `is_deleted`. Keep existing models and tests rather than redesigning them for the scheduler.

**Failure nuance:** A failed dbt build may leave some models updated. Do not assert that all Gold tables remain unchanged after failure; inspect, rerun and validate.

## 7. Orchestration and deployment

### 7.1 Production (ADR-013, ADR-016)

EventBridge Scheduler invokes Lambda at 13:00 Sydney. GitHub Actions invokes the downstream loader and dbt at 13:37 Sydney. The scheduled workflow uses one timezone-aware cron, not dual UTC crons or a DST guard. The simple readiness check fails fast if expected completed manifests are absent. No new orchestration service or durable per-date dedup table is added. Manual GitHub dispatch discovers existing ready/unloaded manifests; it does not require an unimplemented explicit-date input.

### 7.2 Local Airflow

Keep local Docker DAGs `salesforce_cdc_bootstrap` and `salesforce_cdc_daily` for learning, development and tests. Isolate local credentials, checkpoint writers and DuckDB from production Snowflake/S3. The former cloud MWAA plan is superseded and is not an active task.

### 7.3 CI/CD and secrets

`.github/workflows/main.yml` handles Ruff + pytest on push/PR; it does not run dbt (local DuckDB builds and the scheduled prod build are the dbt checks). `.github/workflows/terraform-deploy.yml` handles Terraform plan/apply behind the `production` approval gate. `dbt-daily.yml` handles the production scheduled data job. Use repository-level Snowflake secrets (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`) and `AWS_DBT_ROLE_ARN` as appropriate. `SNOWFLAKE_USER` must be the Snowflake account's exact `login_name`.

AWS authentication uses GitHub OIDC. **Owner decision 2026-12-22: option A selected** — a dedicated least-privilege S3 data-access role (`salesforce-cdc-dbt-daily`, Terraform `terraform/dbt_daily_role.tf`); the existing Terraform CI role is not extended for data access. Trust is locked to this repository's `main` branch using the immutable-ID `sub` form (numeric owner/repo IDs, as in `terraform/ci/trust.json`). **Do not attach the unattended daily job to a GitHub `production` environment requiring human reviewers**, which would block the daily run.

### 7.4 Terraform (ADR-015)

Terraform is the authority for AWS infrastructure. Project-reported adoption, remote-state migration, CI plan/apply and production approval gate were completed by 2026-12-18; preserve actual plan/apply/state and Lambda artifact-hash evidence in the repository. AWS IAM change for ADR-016 (option A role `salesforce-cdc-dbt-daily`) was applied 2026-12-22 via approved Terraform CI. Snowflake objects remain managed by setup SQL, not Terraform.

## 8. Architecture decision record

- **ADR-001:** Durable simulator state, checkpoints and manifests in S3.
- **ADR-002:** Immutable raw events; downstream event-level dedup.
- **ADR-003:** Tombstone DELETE and UNDELETE semantics.
- **ADR-004:** Source-aware event ordering and late-event rebuild.
- **ADR-005:** Controlled Snowflake trial, X-Small compute, 60-second auto-suspend.
- **ADR-006 (superseded for production):** Original Airflow-owned scheduling; now local-only Airflow under ADR-013/016.
- **ADR-007:** Cost control and local DuckDB validation.
- **ADR-008:** Separate extraction and Snowflake load checkpoints.
- **ADR-009:** Event-derived SCD2 rather than latest-state snapshots.
- **ADR-010:** June-2026 scoped initial load with parent closure.
- **ADR-011:** Capture-before-snapshot and overlap reconciliation.
- **ADR-012:** Snapshot baseline provenance, no invented history.
- **ADR-013:** EventBridge Scheduler -> Lambda for cloud landing; no MWAA.
- **ADR-014:** Simulator is the active source; real Salesforce optional.
- **ADR-015:** Terraform adoption for AWS infrastructure.
- **ADR-016:** GitHub Actions daily COPY + dbt at 13:37 Sydney, simple readiness, existing manifests/`OPS.BATCH_LOADS`.

## 9. Repository layout

```text
salesforce_simulator/       scenario simulator and state
bootstrap/                 scoped snapshot and reconciliation
ingestion/                 CDC extract, S3 storage, manifests, Snowflake loader
dags/                      local Airflow DAGs
dbt/                       Bronze, Silver, Gold, tests and profiles
snowflake/                 Snowflake setup SQL (`01_setup.sql`)
terraform/                 AWS infrastructure and state configuration
tests/                     simulator, replay, reconciliation, local e2e
.github/workflows/         main.yml (ruff+pytest), terraform-deploy.yml, dbt-daily.yml (ADR-016, deployed; manual dispatch verified 2026-12-22)
docs/architecture.md       this authoritative architecture
docs/plans/                phase plans, implementation plan, cross-cutting
```

## 10. Implementation phases and acceptance

- **Phase 0:** Repository baseline and historical audit complete.
- **Phase 1:** Deterministic simulator, scoped bootstrap, replay-safe CDC and tests complete as reported.
- **Phase 2:** DuckDB dbt Bronze/Silver/Gold and SCD2 tests complete as reported (historical PASS=68).
- **Phase 3:** S3/Lambda landing and local Airflow; historical Scheduler observation **1/3**, with further daily observation deliberately stopped on 2026-12-21. Do not reopen a three-run gate. Remaining new requirement: simple readiness check in downstream workflow.
- **Phase 4:** Snowflake setup, COPY and manual dbt validated; manual smoke run verified 2026-12-22 (PASS=69, customer_segment checked); remaining: one genuine scheduled 13:37 downstream run.
- **Phase 5:** Real Salesforce adapter dormant/optional, not a core completion gate.
- **Phase 6:** Terraform AWS adoption/remote state/CI deployment reported complete; ADR-016 option A data-access role applied and repository secrets configured 2026-12-22.

## 11. Data quality, recovery and observability

Use existing reconciliation data, manifests, `OPS.BATCH_LOADS`, GitHub workflow logs and dbt tests. Validate extracted/landed/loaded counts, unique event keys, non-overlapping SCD2 intervals, one open current interval per key, Gold grains and relationships. Readiness requires the day's four object manifests (the simulator always emits all four); there is no zero-change-day exception in the current workflow.

**Recovery:** Rerun a failed logical simulator day safely; ignore incomplete S3 batches without completed manifests; use manual `workflow_dispatch` for downstream failures; reconcile interrupted COPY/status mismatches manually if needed; rerun dbt and validate after partial materializations. A missed Lambda landing needs a manual invoke for the missing logical date. No independent freshness-monitor service or new status table is required in this scope.

## 12. Cost and operating constraints

No MWAA, provisioned Airflow, NAT gateway solely for orchestration, or new cloud scheduler. AWS S3, Lambda, EventBridge, IAM and CloudWatch remain usage-based. GitHub Actions cost depends on repository/plan/runner usage, not a universal free guarantee. Snowflake uses X-Small auto-suspend 60 seconds and measured trial credits. Trial expiry was estimated around **2027-01-14**; verify account status before unattended runs beyond expiry.

## 13. Out of scope

- Real-time/sub-minute CDC analytics and Kafka streaming.
- Production-grade continuous real Salesforce subscription operations unless optional Phase 5 is activated.
- Managed/cloud Airflow, Step Functions or additional schedulers.
- New OPS run-status tables, four-state publication protocol, independent freshness service, per-date dedup tables, explicit-date workflow input or mandatory COPY transaction redesign.
- Rewriting already working CDC and dbt models solely for scheduling.

## 14. Definition of done

The scoped snapshot and CDC history are traceable through S3, RAW, Bronze, Silver and Gold without invented historical versions. The active simulator lands data via the genuine 13:00 Sydney Scheduler. The daily GitHub workflow performs a simple completed-manifest check, loads RAW and builds/tests dbt at a **scheduled target of 13:37 Sydney**. Manual smoke run validated 2026-12-22 (**PASS=69**, `dim_account.customer_segment` Enterprise 1 / NULL 12); one genuine scheduled downstream run remains. Repeated loading must not increase logical event counts. The loader `autocommit=False` fix makes COPY and batch-status writes atomic, and the COPY-loaded=0 reconciliation fix (commit `2619a1d`) treats a batch whose RAW rows already match the manifest as loaded instead of failing on Snowflake load-history skips; residual crash-during-COPY risk is recorded rather than claiming unproven exactly-once behavior.

## 15. Implementation status and open decisions

- **Confirmed historical evidence reported:** manual Snowflake dbt PASS=68 on 2026-12-16; Terraform production approval gate on 2026-12-18; historical Scheduler 1/3 observation closed on 2026-12-21.
- **Pending verification:** first genuine scheduled 13:37 end-to-end run (next day). Workflow, secrets, OIDC role and PASS=69 manual smoke verified 2026-12-22. Snowflake trial ends about 2027-01-14: migrate or disable `dbt-daily` before then.
- **Owner decision (2026-12-22):** AWS OIDC role option A (new dedicated data role); option B rejected.

## 16. Terraform adoption (ADR-015)

Terraform owns AWS infrastructure and its controlled deployment path: source revision -> Lambda ZIP artifact -> reviewed Terraform plan -> approved apply. Use protected remote S3 state with native locking. Avoid routine console ZIP uploads; reconcile emergency changes afterward. ADR-016 data-access permission (option A) was applied 2026-12-22.

## 17. Daily transformation scheduling (ADR-016)

The daily cloud chain is split deliberately: **13:00 EventBridge/Lambda/S3** and **13:37 GitHub Actions/COPY/dbt** in `Australia/Sydney`. A single timezone-aware schedule triggers the latter. Before COPY, check existing expected completed manifests once and fail fast if incomplete; no waiting loop. Keep `OPS.BATCH_LOADS`, existing loader, local-only Airflow and current dbt models. `workflow_dispatch` is retained for manual recovery. Do not attach the unattended workflow to a reviewer-gated environment. The first genuine scheduled downstream run, not another three-run Lambda observation, closes ADR-016 acceptance.
