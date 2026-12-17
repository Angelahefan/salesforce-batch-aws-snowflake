# Salesforce CDC Analytics Pipeline — Architecture

**Status:** Revised baseline 2026-12-15; final-state addendum 2026-12-15 evening (§15, ADR-013/014); deployment addendum 2026-12-17 (§16, ADR-015 Terraform)  
**Stack:** Salesforce CDC / scenario simulator · Apache Airflow · AWS S3 · Snowflake · dbt · DuckDB · GitHub Actions · Terraform  
**Document control:** Architecture changes are documented here before corresponding code changes.

## 1. Purpose and scope

Build a portfolio-grade, daily-batch CRM change-data-capture (CDC) analytics pipeline. Initial bootstrap is scoped by a configurable cutoff parameter `initial_load_cutoff` (default **2026-06-01 00:00:00 UTC**, per the June-2026-only requirement) to records created or modified since the cutoff, plus required related records; this is a current-state extraction boundary, not a guarantee of reconstructing every change since June. Changes to Salesforce **Account, Contact, Opportunity, and OpportunityLineItem** are ingested incrementally, retained as immutable events, reconstructed into current-state (SCD1) and historical (SCD2) datasets, and published as Kimball-style analytics marts.

This project demonstrates **CDC + AWS S3 + Airflow orchestration + Snowflake + dbt**. It complements separate batch-file ingestion (ClinicalTrials.gov → Azure Databricks) and Kafka streaming (ASX index → AWS Databricks) projects. Real-time processing is not required here.

## 2. End-to-end architecture

```text
Salesforce CDC (optional Phase 5)     Scenario-based simulator (Phase 1)
                  \                   /
                   CDC canonical event envelope
                              |
                    Apache Airflow daily DAG
             simulate/subscribe → extract → land
                              |
             AWS S3: immutable Parquet event batches
             + simulator state + extraction checkpoints
                              |
                  Snowflake COPY INTO RAW
                    RAW.CDC_EVENTS (append-only)
                              ^
Initial scoped Full Load (June 2026 cutoff + related parent rows)
  → S3 immutable snapshot → RAW.INITIAL_SNAPSHOT
  → bootstrap baseline + CDC overlap reconciliation
  → dbt Silver current state / history
                              |
                   dbt Bronze typed models
                              |
              dbt Silver event normalization
              dedup → ordered change application
                    /                    \
         SCD1 current state         SCD2 history
                    \                    /
                      dbt Gold marts
               dimensions, facts, aggregates
                              |
                    SQL / BI analytics

GitHub Actions: lint, pytest, dbt-duckdb CI (not production scheduling)
DuckDB: local/CI validation; Snowflake: deliberate cloud runs
```

Airflow coordinates dependencies, retries, run identifiers, reconciliation, and operational alerts. S3 is the durable landing/state store; Snowflake is the analytics warehouse; dbt owns transformation logic and tests.

## 3. Source and canonical CDC contract

### 3.1 Phase 1: business-scenario simulator

- Generate reproducible business entities and changes using a stable seed derived from the run date and scenario configuration.
- Simulate realistic Opportunity stage progression: Prospecting → Qualification → Proposal → Negotiation → Closed Won / Closed Lost; amount corrections; account renames and industry changes; contact title changes, departures and reactivations; and creation of related entities and line items.
- Persist simulator state between runs. A rerun of the same logical date must not create a different sequence of events.
- Emit one canonical event per mutation, with `object_name`, `record_id`, `change_type` (`CREATE`, `UPDATE`, `DELETE`, `UNDELETE`), `commit_timestamp` (UTC), `sequence_number`, `changed_fields`, `replay_id`, `payload`, and `source`.
- Simulator `replay_id` is a monotonically increasing integer **within the simulated stream**; this is a simulator convention, not a guarantee about Salesforce's actual replay ID representation.
- CREATE/UPDATE simulator payloads can be full rows; DELETE uses a tombstone. Test partial UPDATE events from the beginning.

### 3.2 Phase 5: optional Salesforce source adapter

- Use a Salesforce Developer Edition org with CDC enabled for the supported objects, subject to org permissions and feature availability.
- Subscribe using the Salesforce Pub/Sub API and map actual ChangeEventHeader metadata into the canonical contract. Salesforce replay IDs are **opaque resume tokens**, not arithmetic counters; persist and replay them as returned by the API.
- A real UPDATE can contain only changed fields. Apply patches against the preceding materialized state, distinguishing absent fields (unchanged) from explicitly null fields (cleared).
- Keep the source-specific subscriber separate from downstream S3, Snowflake, and dbt contracts.
- Confirm OpportunityLineItem CDC support in the chosen org before enabling its real adapter; keep the simulator adapter available if unsupported.

## 4. Initial full load and CDC bootstrap

### 4.1 Scope and cutoff (ADR-010)

**Requirement (2026-12-15): only data since June 2026.** The cutoff is a configuration parameter `initial_load_cutoff`, default `2026-06-01T00:00:00Z`, never hardcoded in extraction logic. It means records **created or modified on or after the cutoff**, using `SystemModstamp >= :initial_load_cutoff` for the initial extraction where supported, **not** `CreatedDate` alone. Changing the parameter and rerunning bootstrap must be idempotent and must not rewrite already-landed snapshot files. This includes older records updated after June. For the simulator, model the same cutoff against a source modification timestamp.

- Scope the four business objects: `Account`, `Contact`, `Opportunity`, `OpportunityLineItem`.
- Extract the qualifying records and the necessary parent/lookup records (including Accounts referenced by Contacts/Opportunities and Opportunities referenced by line items), even if those parents were last modified before the cutoff. Track `scope_reason` (`CUTOFF` or `RELATIONSHIP_CLOSURE`) for audit.
- Define the analytics population explicitly: the selected seed population plus future CDC changes to selected records and newly qualifying records. A CDC update to an older out-of-scope record may bring it into scope; include its complete current row and required parents before publishing it.
- Document whether reports include only in-scope opportunities or all opportunities associated with in-scope accounts. **Default:** only opportunities directly qualifying by cutoff, plus later new/updated opportunities; parent records are included for joins, not to expand fact population automatically.
- The initial extract is a **current snapshot of qualifying records**, not a historical event log. Salesforce Bulk API 2.0 query (or a suitable supported query API) provides the snapshot; use an API and permissions that support the requested objects and fields. A representative filter is:

```sql
SELECT Id, SystemModstamp, CreatedDate /* plus required fields */
FROM Opportunity
WHERE SystemModstamp >= :initial_load_cutoff  -- default 2026-06-01T00:00:00Z
```

Do not treat the example as a complete SOQL projection. Verify object-specific queryability and permissions, including deleted/archived record handling where required.

### 4.2 Consistent bootstrap protocol

1. Establish a **durable CDC capture boundary first** and begin persisting CDC events to S3, including events arriving during the snapshot. For real Salesforce, use the actual Pub/Sub API replay-token semantics; do not derive replay positions by subtracting integers.
2. Extract the scoped snapshot, plus required relationship-closure records, into immutable S3 files with `snapshot_id`, `snapshot_started_at`, `snapshot_completed_at`, source and scope metadata. A multi-object Bulk API extract is not a single transactional point-in-time snapshot.
3. Load snapshot rows into a dedicated `RAW.INITIAL_SNAPSHOT` dataset, **separate from** `RAW.CDC_EVENTS`. Do not invent CREATE events or source commit timestamps for snapshot rows.
4. Reconcile snapshot counts and references. Materialize a baseline state, then resolve CDC changes captured during the extraction using a documented per-record ordering and overlap strategy. Where an exact source-consistent boundary cannot be established, reconcile changed IDs against Salesforce after the snapshot and re-extract them before declaring bootstrap complete.
5. Record the bootstrap completion boundary and switch to ongoing CDC processing without gaps. Keep snapshot and CDC ingestion watermarks independent; rerunning bootstrap must be idempotent.
6. If CDC replay retention has expired or continuity cannot be proven, **stop publishing as complete**, repeat snapshot/reconciliation, and reset the capture boundary safely.

**Historical truth limitation:** The first SCD2 interval for each snapshot record begins at a documented **baseline/as-observed time**, not at `CreatedDate`, `SystemModstamp`, or 2026-06-01 as if the full historical sequence were known. Changes between June 1 and the first captured CDC event cannot be reconstructed without historical events or another trusted historical source. Preserve `history_origin = 'INITIAL_SNAPSHOT'` versus `'CDC'` and a `history_complete_from` marker.

### 4.3 Simulator bootstrap tests

Generate entities whose creation/modification dates straddle the June cutoff, including old Accounts referenced by new Opportunities, old records updated since June, deletes during extraction, and CDC updates concurrent with snapshotting. Assert scoped population, relationship closure, replay continuity, correct current state, and no invented pre-bootstrap SCD2 versions.

## 5. Storage, extraction and loading

### 5.1 S3 layout

```text
s3://<bucket>/salesforce-cdc/bootstrap/snapshot_id=<id>/object=<object>/
s3://<bucket>/salesforce-cdc/landing/object=<object>/run_date=YYYY-MM-DD/batch_id=<id>/part-*.parquet
s3://<bucket>/salesforce-cdc/state/simulator/...
s3://<bucket>/salesforce-cdc/state/checkpoints/...
s3://<bucket>/salesforce-cdc/manifests/...
```

Enable bucket versioning, encryption, least-privilege IAM access, and appropriate retention. Partition paths describe **landing date**, not necessarily CDC commit date. Store event IDs, ingestion metadata, and batch IDs in each row.

### 5.2 Checkpoint and recovery protocol

1. Airflow acquires a single-writer lock for each source stream and reads its last committed checkpoint.
2. Extract the next bounded set of events; assign a deterministic `batch_id` and write Parquet to a temporary S3 location.
3. Verify written files and publish an immutable batch manifest (object, event range, count, checksum, file paths).
4. Advance the **extraction checkpoint only after the manifest and files are durably committed**. If the process fails earlier, retry the same range.
5. Snowflake loading uses a **separate load watermark / batch status**. A failed COPY must not cause the extraction checkpoint to move backwards or lose already-landed events.
6. Reconciliation compares extracted, landed, loaded, and accepted unique events. Recovery may reprocess a batch; event-level deduplication guarantees the same derived result.

For a simulator, store state and its event/checkpoint boundary consistently so a crash cannot commit simulator mutations without recoverable events. Use S3 versioning and manifest-based recovery. For real Salesforce, track resume-token retention limits and define a resnapshot/reconciliation procedure when a token expires.

### 5.3 Snowflake RAW

Create an S3 storage integration, external stage, file format, append-only `RAW.CDC_EVENTS` table, and separate immutable `RAW.INITIAL_SNAPSHOT` table. Load Parquet using `COPY INTO`, with Airflow tracking file/batch status. Preserve the original payload in a `VARIANT` column and keep typed metadata columns for event identity, ordering, and ingestion audit.

`COPY INTO` file-load tracking helps avoid duplicate file loads, but **does not replace event-level deduplication**. Define a stable `event_key` from source identity and source event coordinates; use it to collapse retries/duplicates in dbt Silver. Never assume `replay_id` is globally unique across objects or subscriptions.

## 6. dbt transformation layers

### 6.1 Bronze

- Typed, minimally transformed views of RAW events, split by object.
- Validate required envelope fields, allowed change types, and payload schema versions.
- Retain ingestion timestamps separately from source commit timestamps.

### 6.2 Silver: ordered event application

- Deduplicate by stable `event_key` before state reconstruction.
- Apply **all distinct changes in deterministic source order** to each business key, including partial UPDATE patches and DELETE/UNDELETE transitions.
- Use source-provided ordering metadata appropriate to the adapter. `(commit_timestamp, sequence_number)` may be used for simulator ordering, with a stable tie-breaker; do not assume this pair alone totally orders all real Salesforce events.
- Seed state from the reconciled initial snapshot, then apply captured CDC events without inventing earlier versions. Mark baseline history origin and completeness.
- Build `silver_<object>_current` as SCD1 current state, retaining `is_deleted` tombstones internally. Expose active-only views for consumers.
- Build `silver_<object>_history` as SCD2 intervals: `valid_from` inclusive, `valid_to` exclusive, `is_current`, and `is_deleted`. Derive intervals from the **ordered change log**, not merely from daily latest-state snapshots.
- Backfilled events must be replayed through the ordered history-building logic to reconstruct intermediate versions and correct validity boundaries. A dbt snapshot run against only the latest state cannot recover versions it never observed.

**History implementation choice:** Prefer explicit dbt incremental models for event-derived SCD2 intervals, with deterministic rebuild of affected business keys when late events arrive. dbt snapshots may be used for supplementary observed-state auditing, but are not the authoritative historical CDC reconstruction mechanism.

### 6.3 Gold: Kimball marts

- `dim_account`, `dim_contact`, `dim_opportunity_stage`, `dim_date`.
- `fct_opportunity`, `fct_opportunity_line_item`, `agg_sales_pipeline`.
- Define grain explicitly: one row per opportunity (current fact), one row per opportunity line item (current fact), and documented grain for pipeline aggregates.
- Historical reporting must join facts to the correct dimension version when using SCD2 dimensions; current reporting may use active/current dimensions.
- Preserve deleted entity keys or unknown-member handling so historical facts remain joinable.
- Enforce referential and monetary consistency checks, especially opportunity/line-item relationships and aggregate amounts.

## 7. Airflow orchestration

**Scheduler:** Apache Airflow, daily schedule in UTC, with explicit logical run dates. Run catch-up only when supported by simulator and extraction idempotency; prevent overlapping writes for the same source stream.

### Bootstrap DAG: `salesforce_cdc_bootstrap` (manual / one-time)

```text
start_capture_and_persist_cdc → extract_scoped_snapshot → extract_related_parents
→ land_snapshot_s3 → load_raw_snapshot → reconcile_snapshot_and_overlap
→ seed_silver_baseline → apply_buffered_cdc → validate_bootstrap → mark_ready
```

For real Salesforce, reliable CDC capture must continue independently of the daily transformation DAG while bootstrap runs. A scheduled batch-only subscriber is a portfolio simplification with a documented replay-retention risk, not a guaranteed production capture service.

### Daily DAG: `salesforce_cdc_daily`

```text
start
  → acquire_source_lock
  → prepare_source_state
  → generate_or_subscribe_cdc
  → extract_and_land_s3
  → validate_manifest_and_commit_extract_checkpoint
  → snowflake_copy_raw
  → reconcile_raw
  → dbt_run_bronze_silver
  → dbt_run_gold
  → dbt_test
  → publish_reconciliation_and_alerts
  → release_lock
```

The lock must also be released on failure. Design each task to be retry-safe, use durable batch IDs, and keep Airflow metadata separate from source checkpoints. Where useful, dbt `build` may combine model execution and tests, but the dependency order must still ensure reconciliation and required tests gate downstream publication.

**Development mode:** Airflow runs against local simulator + local Parquet + DuckDB without requiring Snowflake credentials. **Cloud mode:** S3 landing + Snowflake RAW/dbt. Airflow can be run locally via Docker Compose for the portfolio MVP; a managed service is not required.

**Where Airflow runs (cost decision, 2026-12-15):** Companies typically run Airflow on a managed service (AWS MWAA, Google Cloud Composer, Astronomer) or self-hosted on EC2/ECS/Kubernetes. Provisioned MWAA starts around US$212/month (mw1.micro) and is out of scope. The chosen cloud option is **Amazon MWAA Serverless** (available in ap-southeast-2 Sydney): no always-on environment, billed per task-hour (~US$0.088/hour, 1-minute minimum per task). A daily DAG of ~10 tasks averaging 2 minutes costs roughly US$1/month. Local Docker Compose remains the development environment for DAG authoring and testing before deploying the workflow to MWAA Serverless. Fallback if MWAA Serverless operator support blocks a task: self-host Airflow in Docker on a small Lightsail/EC2 instance (~US$10–50/month), accepting the operational overhead. Checkpoint/replay catch-up still applies, so a missed day is recovered exactly by the next run.

**Networking / lowest-cost constraint:** MWAA Serverless tasks have no internet access by default. Do **not** attach a VPC with a NAT gateway (Sydney NAT ≈ US$43/month, ~40× the task cost). MWAA Serverless tasks perform AWS-internal orchestration only and invoke Lambda functions (simulator, extract, dbt runner) or ECS Fargate tasks with public IP for anything that must reach Salesforce or Snowflake; Snowflake COPY pulls Parquet from S3. No NAT gateway, no provisioned MWAA, no always-on compute anywhere in the design. Target run cost ≈ US$1/month, eligible for AWS promotional credits subject to the credit's applicable-products list.

**GitHub Actions** runs lint, unit tests, local end-to-end tests, and dbt-duckdb builds on push/PR. It does not schedule the daily production pipeline.

## 8. Architecture decisions (ADRs)

- **ADR-001 | Durable state in S3.** Simulator state, extraction checkpoints, immutable manifests, and Parquet landing persist outside GitHub Actions artifacts.
- **ADR-002 | Immutable raw events.** Preserve every landed source event; deduplicate by event identity in downstream transformations. Reprocessing a batch must not change the final result.
- **ADR-003 | Soft-delete semantics.** DELETE creates a tombstone; active current views exclude it; SCD2 closes the prior active interval and records the deleted state. UNDELETE starts a new active interval. RAW and Silver history are never physically deleted as part of normal CDC processing.
- **ADR-004 | Event ordering.** Dedup by event key; reconstruct changes in a stable, source-aware order. Late arrivals trigger affected-key history recomputation.
- **ADR-005 | Controlled Snowflake trial.** Start Snowflake only after simulator, local dbt, S3, and Airflow workflows pass. Use X-Small compute, auto-suspend 60 seconds, auto-resume, and resource-monitor alerts. Check current trial terms at registration rather than relying on a fixed historical offer.
- **ADR-006 | Airflow owns orchestration.** Airflow handles daily DAG scheduling, retries, dependency management, monitoring, and reconciliation. GitHub Actions is CI/CD only.
- **ADR-007 | Cost control.** DuckDB for local/CI; deliberate Snowflake runs; S3 lifecycle policies only where retrieval/restore behavior fits the project. Do not archive files needed for immediate backfill without planning restoration.
- **ADR-008 | Independent checkpoints.** Extraction durability and warehouse-load completion are tracked separately. Checkpoints advance only at their respective successful durability boundaries.
- **ADR-009 | Event-derived SCD2.** Reconstruct complete source history from ordered CDC events, not from snapshots of the latest state alone; initial snapshot provides a baseline, not missing historical transitions.
- **ADR-010 | June 2026 scoped initial load.** Use configurable `initial_load_cutoff` (default `2026-06-01T00:00:00Z`) with `SystemModstamp >= :initial_load_cutoff` (created **or** modified) for initial eligibility, include required relationship closure, and record why each row is included. The cutoff is not a claim of complete historical change coverage since June.
- **ADR-011 | Bootstrap before CDC-only operation.** Persist CDC during snapshot extraction, reconcile overlap, separate RAW snapshot from RAW events, and publish only after continuity checks. Snapshot and CDC have independent checkpoints.
- **ADR-012 | SCD2 baseline provenance.** Record snapshot observation time and history origin; never backdate an unknown SCD2 version to June 1 or to a record's creation date.

## 9. Repository layout

```text
salesforce_simulator/    scenario generator, deterministic state and events
bootstrap/              scoped full-load, relationship closure, overlap reconciliation
ingestion/              source adapters, CDC extract, S3/local storage,
                        manifests, Snowflake loader, reconciliation
dags/                   salesforce_cdc_bootstrap.py, salesforce_cdc_daily.py, Airflow helpers
dbt/                    models/bronze, models/silver, models/gold,
                        seeds, macros, tests, profiles examples
sql/                    snowflake_raw_setup.sql, roles and grants
tests/                  simulator, checkpoints, partial updates,
                        ordering, history, local end-to-end
docs/                   architecture.md, phase plans, runbook
terraform/              AWS infrastructure as code (S3, Lambda,
                        EventBridge Scheduler, IAM) + import blocks
snowflake/              01_setup.sql — one-time Snowflake objects
lambda/                 runner.py — Lambda entry point (zip-deployed)
.github/workflows/      ci.yml (pytest, ruff, dbt-duckdb)
docker-compose.yml      local Airflow environment
```

Keep credentials in environment variables or a secrets backend; never commit Salesforce tokens, Snowflake keys, or AWS secrets.

## 10. Implementation phases and acceptance criteria

### Phase 1 — Simulator and CDC extraction (local)

- Build seeded business scenarios for all four entities and canonical CDC envelopes.
- Implement a simulated June 2026 scoped initial snapshot and relationship closure, with deterministic overlap cases.
- Implement immutable local landing, durable simulator state, and replay-safe extraction.
- Scope control: single-writer locking, batch manifests with checksums, and alerting are **Phase 3** concerns (when S3 and Airflow arrive). Phase 1 proves event semantics locally first; do not build the full recovery machinery before the simulator and extract run green.
- Test duplicate events, partial UPDATE, DELETE, UNDELETE, crash recovery, and deterministic reruns.
- **Acceptance:** Two consecutive logical daily runs produce correct current state and historical intervals; a deleted contact is absent from active current views but retained in history; retry produces no new unique events.

### Phase 2 — dbt modelling and tests (DuckDB)

- Implement Bronze, ordered Silver event application, SCD1, event-derived SCD2, and Gold marts.
- Seed SCD1/SCD2 baseline from the snapshot and test CDC overlap, late updates, and incomplete pre-bootstrap history markers.
- Add unique/not-null, relationships, accepted-values, freshness, and custom CDC consistency tests.
- Test late-arriving events and multi-change same-day histories.
- **Acceptance:** `dbt build --target local` passes; documented history intervals match event timelines; model documentation generated.

### Phase 3 — AWS S3 and Airflow orchestration

- Configure S3 versioning, permissions, state/checkpoint paths, and landing manifests.
- Implement Airflow bootstrap and daily DAGs with retries, locking, reconciliation, and failure alerts. This is where the §5.2 manifest/checkpoint protocol and single-writer lock are implemented in full.
- Add GitHub Actions CI for pytest, ruff, and local dbt build.
- **Acceptance:** Three consecutive Airflow scheduled runs land valid partitions; simulated missed-day and failed-task recovery catch up without gaps or duplicated logical events.

### Phase 4 — Snowflake integration

- Activate Snowflake after Phases 1–3 pass; create database, RAW/BRONZE/SILVER/GOLD/OPS schemas, X-Small warehouse, storage integration, stage, and RAW table.
- Load the scoped initial snapshot into `RAW.INITIAL_SNAPSHOT` and backfill retained S3 CDC event batches into `RAW.CDC_EVENTS`; reconcile overlap and build dbt models with `--target dev`.
- Reconcile RAW unique-event counts and final state/history with DuckDB outputs; record warehouse credits.
- **Acceptance:** Gold marts are queryable; pre-registration historical transitions are present with correct validity windows; tests and reconciliation pass.

### Phase 5 — Optional real Salesforce CDC adapter

- First verify in the actual org which of the four objects support CDC (OpportunityLineItem support must be confirmed, not assumed); enable CDC only for supported objects and keep the simulator adapter for any unsupported object.
- Configure Developer Edition CDC and Pub/Sub API subscription for supported objects.
- Run a real scoped Salesforce Bulk API initial load (June 2026 cutoff + relationship closure), validate capture-before-snapshot bootstrap and reconcile concurrent changes.
- Store opaque replay tokens, handle partial payloads, and validate reconnect/recovery behavior.
- Run UI edit/delete tests and verify downstream SCD1/SCD2 and Gold results after the next Airflow DAG.
- **Acceptance:** Supported Salesforce changes propagate to Snowflake Gold; simulator can be disabled without modifying downstream contracts.

## 11. Data quality, reconciliation and observability

Per Airflow run and object, record bootstrap snapshot ID, scope cutoff, relationship-closure count, baseline completeness, and: `run_id`, `batch_id`, source range/token, extracted count, landed count, RAW loaded count, unique-event count, duplicate count, rejected count, checkpoint before/after, status, and timestamps in an OPS reconciliation table.

**Controls:**

- Source freshness: warning after 26 hours, error after 50 hours for a daily cadence, with documented exceptions for intentionally idle sources.
- No missing event ranges for the simulator; real Salesforce continuity assessed using API semantics and reconciliation rather than numeric replay-ID gaps.
- Unique event keys; required IDs/timestamps; accepted change types; valid SCD2 non-overlapping intervals and at most one open interval per key.
- Facts have valid dimension references or an explicit unknown-member strategy.
- Alerts on DAG failure, manifest mismatch, COPY failure, dbt test failure, and source-token expiration.

**Recovery:** Rerun failed Airflow tasks safely. Re-load durable S3 batches if Snowflake loading fails. Rebuild affected-key history after late events. Never advance a checkpoint merely because an upstream task started or a downstream load was attempted.

## 12. Cost and operating constraints

- Develop and validate locally with DuckDB and Docker Compose Airflow; run the daily DAG on MWAA Serverless (pay per task-hour, ~US$1/month at this volume). Do not deploy provisioned MWAA.
- Use a single S3 bucket/prefix hierarchy with versioning and lifecycle settings appropriate for replay requirements.
- Use Snowflake X-Small, auto-suspend after 60 seconds, and monitor credit consumption; execute cloud builds intentionally during the trial.
- Keep simulator and extraction volumes small and reproducible. Avoid provisioned, always-on MWAA for this MVP; MWAA Serverless is the proposed cloud option subject to compatibility and cost validation.

## 13. Out of scope

- Sub-minute/real-time CDC analytics and Kafka-based event streaming.
- Production-grade Salesforce high-volume subscription operations or guaranteed infinite replay retention.
- ~~Terraform or full infrastructure-as-code deployment.~~ Superseded 2026-12-15/17: Terraform adopted for AWS infrastructure (§15, §16 ADR-015).
- A second scheduler alongside Airflow; GitHub Actions remains CI/CD only.

## 14. Definition of done

The pipeline can bootstrap a June 2026 scoped population, preserve necessary parent records, and reconcile CDC changes occurring during the initial load without fabricating earlier history. It can run repeatedly from a clean environment; Airflow reliably orchestrates extraction, S3 landing, Snowflake loading, dbt transformations, and tests; a failed run recovers without data loss or duplicate logical results; and a documented business scenario can be traced from a CDC event to current-state, SCD2 history, and Gold analytics output.

## 15. Final-state addendum (2026-12-15 evening)

This addendum records implementation reality; it does not rewrite the baseline above. Where §2/§7/§12 describe MWAA Serverless as the cloud scheduler and §3.2/Phase 5 describe a real Salesforce org, the decisions below supersede them for the current build.

- **ADR-013 | EventBridge Scheduler fallback (supersedes MWAA Serverless for cloud scheduling).** Creating an MWAA Serverless workflow in the account failed with `SubscriptionRequiredException`, most likely because the AWS account is on the Free plan (MWAA has no free tier; Sydney ap-southeast-2 itself is a supported region). Decision: do not upgrade the account plan for this project. Cloud scheduling is **Amazon EventBridge Scheduler → Lambda** (`salesforce-cdc-runner`), daily 13:00 Australia/Sydney (= 02:00 UTC), payload `{"step": "daily", "logical_date": "<aws.scheduler.scheduled-time>"}`; the runner normalizes the Scheduler timestamp to a logical date. Airflow DAGs remain in the repo and run locally via Docker Compose for development/portfolio demonstration; they are not the cloud scheduler. Trade-off: no Airflow catchup in the cloud — a missed day is recovered by manually invoking the Lambda for that logical date, which is safe because steps are idempotent (deterministic batch_id, CAS checkpoints, simulator state in S3). If the account later moves to a Paid plan, MWAA Serverless can invoke the same Lambda steps unchanged (see `docs/mwaa-serverless.md`, now a dormant design note).
- **ADR-014 | Simulator is the source (supersedes Phase 5 as a planned step).** No real Salesforce Developer Edition org will be used. The scenario simulator is the Salesforce-shaped CDC source/trigger: it emits canonical CREATE/UPDATE/DELETE/UNDELETE events (including partial UPDATE) for Account/Contact/Opportunity/OpportunityLineItem, and everything downstream (S3 landing, manifests, checkpoints, dbt Bronze/Silver/Gold) is source-agnostic by design. The Phase 5 Salesforce adapter code (`ingestion/salesforce_cdc.py`, `salesforce_rest.py`, `salesforce_pubsub.py`) is a **dormant optional extension, fixture-tested only** — it has never connected to a real org, and no claim of real Salesforce integration should be made. `docs/salesforce-dev-org-runbook.md` is retained only as a future-option note.
- **Terraform IaC.** The manually created AWS resources (S3 bucket `angela-salesforce-cdc`, IAM roles/policies, Lambda, EventBridge schedule) are codified in `terraform/` with import blocks for the existing resources, so `terraform plan` should show no recreation (one caveat: the console-generated Scheduler execution role is replaced by a Terraform-defined role on first apply). This supersedes the "Terraform out of scope" line in §13. Not yet applied from Terraform; plan review is the owner's step.
- **CI live.** GitHub Actions CI (ruff, pytest, dbt-duckdb build) is created and green on `main`.
- **Verified vs pending (honest status, 2026-12-15).** Cloud-verified: Lambda `daily` test (10 events) and `bootstrap` test (snapshot 16 rows, closure 2) against S3 on 2026-12-15. Pending, **not** verified: three consecutive scheduled EventBridge runs (first due 2026-12-16 13:00 Sydney), Snowflake trial registration and Phase 4 live run (deliberately after the scheduled runs, per ADR-005), and any real Salesforce connection (not planned, ADR-014).

## 16. Deployment architecture (addendum 2026-12-17)

Deployment is split into four layers. Each layer has one owner mechanism; mixing them (e.g. creating AWS resources by hand after Terraform adoption, or editing Snowflake objects outside the setup script) is what causes deployment drift.

| Layer | Mechanism | What it owns | Current state (2026-12-17) |
|---|---|---|---|
| 1. AWS infrastructure | **Terraform** (`terraform/`) | S3 bucket + versioning/encryption/public-access block, Lambda function config, EventBridge Scheduler schedule, IAM roles/policies | Code written with `import` blocks adopting the manually created resources; `terraform validate` passes; **not yet applied** — first plan review is the owner's gate |
| 2. Pipeline code | **GitHub + CI** (GitHub Actions) | Python simulator/ingestion/bootstrap, Lambda `runner.py`, tests | CI green (ruff, pytest, dbt-duckdb). CI does **not** deploy the Lambda yet; the zip is still uploaded manually until Terraform apply (layer 1) or a CI deploy step takes over |
| 3. Snowflake objects | **Setup SQL** (`snowflake/01_setup.sql`) | Database, warehouse, roles, storage integration, external stage, RAW tables | Run live 2026-12-15; stage LIST and COPY into RAW verified. One-time script, versioned in Git, not part of the daily pipeline or the Lambda zip |
| 4. Transformation models | **dbt** (`dbt/`) | Bronze/Silver/Gold models, seeds, tests | `dbt build --target prod` on Snowflake verified 2026-12-16: PASS=68, reconciliation dim_account 6 / dim_contact 6 / fct_opportunity 4 / dim_date 4018 |

### ADR-015 | Adopt Terraform for AWS infrastructure (2026-12-17)

**Context.** The AWS resources were created manually in the console on 2026-12-15 and codified in `terraform/` the same day, but Terraform was never applied, and the Lambda code package was uploaded by hand. On 2026-12-16 the first scheduled EventBridge run failed (`ValueError: Invalid isoformat string: '2026-12-16T02:00:00Z'`) because the deployed Lambda still ran a zip uploaded **before** the timestamp-normalization fix — the fix was in GitHub, the running code was not. Manual console creation + manual zip upload is exactly the drift mechanism; a manual re-upload fixed the incident, but nothing prevents recurrence.

**Decision.** Terraform becomes the single owner of AWS infrastructure (layer 1 above), adopting the existing manually created resources via `import` blocks so nothing is recreated. The Lambda resource tracks the deployment package with `source_code_hash = filebase64sha256(...)`, so after adoption a rebuilt zip changes the hash and `terraform apply` updates the function code — code in Git and code running in Lambda can no longer silently diverge, provided the zip is rebuilt from the repo before apply. Snowflake objects stay with setup SQL (layer 3) and models stay with dbt (layer 4); Terraform does not manage them. This is the common company split: platform/DevOps own account-level foundations, the data engineer owns pipeline resources (bucket, Lambda, schedule, roles) in the same repo as the pipeline code.

**Process (plan → review → apply).**

1. Change `terraform/*.tf` in a branch/PR like any code change.
2. `terraform init` → `terraform fmt -check` → `terraform validate` → `terraform plan`. The plan output is the review artifact: it must show imports and in-place updates only. **If the plan wants to destroy/recreate the bucket, Lambda, or schedule, stop and fix the config to match reality first** (see `terraform/README.md`).
3. `terraform apply` only after plan review. In a company this runs in CI (PR triggers plan, merge triggers apply, production apply behind an approval); in this project the owner runs it locally with their AWS credentials.
4. After the first successful apply, delete the `import` blocks. Known first-apply change: the console-generated Scheduler execution role is replaced by the Terraform-defined `salesforce-cdc-scheduler-role` (in-place schedule target update); the old console role can then be deleted manually in IAM.

**State backend.** State is local for now and `terraform.tfstate*` is never committed. The target is a remote S3 backend with DynamoDB locking (state in S3, lock table prevents concurrent applies). That backend has a chicken-and-egg bootstrap: the state bucket and lock table must exist before `terraform init` can use them, so they are created manually or by a separate bootstrap module, then the commented `backend "s3"` block in `terraform/main.tf` is enabled and state migrated with `terraform init -migrate-state`. Until then, only one person/machine may run apply.

**Honest current state.** Terraform is written and validated but **not applied**; until the first apply, AWS resources remain console-created and the Lambda zip remains a manual upload, so the 2026-12-16 drift failure mode is mitigated by process (rebuild + re-upload zip after code changes), not yet eliminated by tooling. CI runs tests only and does not deploy Lambda or run Terraform. Airflow remains local-Docker only (ADR-013). Scheduled-run acceptance is three consecutive true EventBridge runs; the failed 2026-12-16 run and the manual recovery invoke do not count, so acceptance runs 2026-12-17/18/19 13:00 Australia/Sydney. Execution plan: `docs/plans/phase-6-terraform-adoption.md` (Phase 6).
