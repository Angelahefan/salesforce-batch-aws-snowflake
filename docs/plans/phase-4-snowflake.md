# Phase 4 — Snowflake RAW, dbt deployment and reconciliation


**Status (2026-12-15): Code prepared and pushed** (`531db7e`: setup SQL, manifest COPY loader, dbt cross-adapter macros, trial runbook; prod compile verified offline). **Snowflake trial not registered and nothing run live** — registration deliberately after the 3 scheduled S3 runs.
**Entry gate:** Phase 1–3 tests and three scheduled cloud runs pass. **Goal:** Cloud analytics on a controlled trial budget.

## 4.1 Trial and warehouse guardrails
1. Register Snowflake only after entry gate. Record account region/cloud, trial start/end and current trial credit terms.
2. Create X-Small warehouse with auto-suspend 60 seconds and auto-resume; set resource-monitor alerts where supported and configure manual cost checks.
3. Use separate least-privilege loader and dbt roles; secrets in AWS Secrets Manager or equivalent.

## 4.2 Snowflake objects
1. Write `sql/snowflake_raw_setup.sql`: database, `RAW`, `BRONZE`, `SILVER`, `GOLD`, `OPS` schemas, storage integration, S3 external stage, Parquet file format, grants.
2. Create append-only `RAW.CDC_EVENTS` with event metadata and VARIANT payload, and separate `RAW.INITIAL_SNAPSHOT` with snapshot ID, scope reason, observed timestamp and payload.
3. Create `OPS.BATCH_LOADS` and `OPS.RUN_RECONCILIATION` with unique batch/snapshot identity, load state, row counts and timestamps.

## 4.3 Initial backfill and daily load
1. Enumerate immutable snapshot manifests and CDC manifests from S3; validate counts/checksums.
2. `COPY INTO` initial snapshot and historical CDC batches, recording file/batch outcomes. Snowflake COPY file tracking does **not** replace dbt event-level dedup.
3. Reconcile snapshot/CDC overlap, seed baseline, and apply CDC in order; record incomplete pre-bootstrap history markers.
4. Set the separate Snowflake load watermark only after COPY and row-count reconciliation succeed.
5. Enable daily Airflow load → dbt → tests → publish only when reconciliation passes.

## 4.4 dbt and comparison
```bash
cd dbt
dbt build --target dev
dbt docs generate --target dev
```
Compare against DuckDB: distinct event keys, current active/deleted counts, exact current values for test IDs, SCD2 interval boundaries, and Gold fact/aggregate totals. Explain any platform-specific type/casting differences.

## 4.5 Failure tests
- COPY retry of same files; duplicate event across different files; Snowflake unavailable after S3 landing; dbt failure after successful COPY; late event requiring affected-key history rebuild.
- Validate no event loss, no duplicated logical current/history rows, and independent extraction/load checkpoints.

## Acceptance
- [ ] Gold marts queryable in Snowflake and dbt tests pass.
- [ ] Pre-registration simulator CDC history reconstructed accurately, while earlier unknown history is not invented.
- [ ] Counts and selected records match DuckDB; OPS run reconciliation is populated.
- [ ] Warehouse credits and cloud cost measured and documented.

## Deliverables
Setup SQL, Snowflake dbt profile/config, OPS tables, reconciliation report, query screenshots and spend log.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.
