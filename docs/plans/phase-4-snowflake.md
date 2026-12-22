# Phase 4 — Snowflake RAW, dbt deployment and reconciliation


**Status (2026-12-22):** Snowflake trial live; setup SQL, stage LIST and
COPY verified 2026-12-15; `dbt build --target prod` PASS=68 on 2026-12-16
(dim_account 6 / dim_contact 6 / fct_opportunity 4 / dim_date 4018).
Daily COPY + dbt scheduling added by ADR-016 (GitHub Actions `dbt-daily.yml`,
approved and deployed 2026-12-22; manual dispatch verified PASS=69 and `customer_segment` Enterprise 1 / NULL 12; first genuine scheduled run pending next day). Trial ends about 2027-01-14 — migrate or disable `dbt-daily` before then.
**Entry gate:** Phase 1–3 tests pass and cloud landing is verified (historical three-run Scheduler observation closed at 1/3 on 2026-12-21; not reopened). **Goal:** Cloud analytics on a controlled trial budget.

## 4.1 Trial and warehouse guardrails
1. Register Snowflake only after entry gate. Record account region/cloud, trial start/end and current trial credit terms.
2. Create X-Small warehouse with auto-suspend 60 seconds and auto-resume; set resource-monitor alerts where supported and configure manual cost checks.
3. Use separate least-privilege loader and dbt roles. Credentials for the
   daily workflow are GitHub Secrets (`SNOWFLAKE_ACCOUNT`/`SNOWFLAKE_USER`/
   `SNOWFLAKE_PASSWORD`); S3 manifest access is via AWS OIDC
   (`AWS_DBT_ROLE_ARN`). `SNOWFLAKE_USER` must be the exact login_name.

## 4.2 Snowflake objects
1. Write `snowflake/01_setup.sql`: database, `RAW`, `BRONZE`, `SILVER`, `GOLD`, `OPS` schemas, storage integration, S3 external stage, Parquet file format, grants.
2. Create append-only `RAW.CDC_EVENTS` with event metadata and VARIANT payload, and separate `RAW.INITIAL_SNAPSHOT` with snapshot ID, scope reason, observed timestamp and payload.
3. Create `OPS.BATCH_LOADS` and `OPS.RUN_RECONCILIATION` with unique batch/snapshot identity, load state, row counts and timestamps.

## 4.3 Initial backfill and daily load
1. Enumerate immutable snapshot manifests and CDC manifests from S3; validate counts/checksums.
2. `COPY INTO` initial snapshot and historical CDC batches, recording file/batch outcomes. Snowflake COPY file tracking does **not** replace dbt event-level dedup.
3. Reconcile snapshot/CDC overlap, seed baseline, and apply CDC in order; record incomplete pre-bootstrap history markers.
4. Set the separate Snowflake load watermark only after COPY and row-count reconciliation succeed.
5. Daily load runs automatically (ADR-016): GitHub Actions at 13:37
   Australia/Sydney runs `python -m ingestion.snowflake_loader` (idempotent
   COPY, skips `LOADED` batches) then `dbt build --target prod`. Publish is
   implicit in dbt success; a failed dbt run may leave some Gold models updated; inspect and revalidate before relying on Gold. Manual rerun = `workflow_dispatch`.

## 4.4 dbt and comparison
```bash
cd dbt
dbt build --target prod --profiles-dir .
```

(Local DuckDB comparison still uses `--target local`.)
Compare against DuckDB: distinct event keys, current active/deleted counts, exact current values for test IDs, SCD2 interval boundaries, and Gold fact/aggregate totals. Explain any platform-specific type/casting differences.

## 4.5 Failure tests
- COPY retry of same files; duplicate event across different files; Snowflake unavailable after S3 landing; dbt failure after successful COPY; late event requiring affected-key history rebuild.
- Validate no event loss, no duplicated logical current/history rows, and independent extraction/load checkpoints.

## Acceptance
- [x] Gold marts queryable in Snowflake and dbt tests pass (PASS=68, 2026-12-16; expected PASS=69 after `customer_segment`).
- [x] Pre-registration simulator CDC history reconstructed accurately, while earlier unknown history is not invented.
- [x] Counts and selected records match DuckDB; OPS run reconciliation is populated (reconciliation 2026-12-16).
- [ ] Warehouse credits and cloud cost measured and documented.
- [ ] One genuine scheduled `dbt-daily` run (not only manual dispatch)
      loads the day's manifest and dbt tests pass.

## Deliverables
Setup SQL, Snowflake dbt profile/config, OPS tables, reconciliation report, query screenshots and spend log.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.
