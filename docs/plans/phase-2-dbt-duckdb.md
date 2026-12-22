# Phase 2 — dbt Bronze, Silver, Gold on DuckDB


**Status (2026-12-15): Complete and pushed** (`c334574`, dbt build PASS=68 on DuckDB — historical, before `customer_segment`; expected PASS=69 now).
**Goal:** Reproduce correct current state and event-derived history entirely locally.

## 2.1 Setup and RAW simulation
1. Initialize `dbt/` with `dbt-duckdb` target `local` and `dbt-snowflake` target `dev` placeholders; do not commit credentials.
2. Load Phase 1 snapshot/events into DuckDB raw tables with the same logical schemas as Snowflake `RAW.INITIAL_SNAPSHOT` and `RAW.CDC_EVENTS`.
3. Create `dbt/models/bronze/bronze_sources.yml`, freshness configuration and model contracts; note that idle sources require freshness exceptions.

## 2.2 Bronze
1. Build `bronze_cdc_events` and `bronze_initial_snapshot` plus typed per-object views.
2. Parse timestamps as UTC, preserve source commit and ingestion times separately; validate change type, schema version, IDs and source stream.
3. Quarantine malformed events with explicit reason rather than silently dropping them.

## 2.3 Silver event engine
1. Dedup by `event_key`; order by simulator source order `(commit_timestamp, sequence_number, event_key)`; source adapter must supply an authoritative ordering rule for real Salesforce.
2. Initialize each record from reconciled baseline. For events overlapping snapshot extraction, use reconciliation/cutover metadata to avoid rolling the record backwards.
3. Apply every distinct event, including partial patches, tombstones and undeletes. Build `silver_<object>_current` keyed by business ID with `is_deleted`; create active-only views.
4. Build `silver_<object>_history` with half-open `[valid_from, valid_to)` intervals, `is_current`, `is_deleted`, `history_origin`, `history_complete_from`.
5. On late-arriving events, deterministically recompute **all affected key histories** and MERGE/replace those keys; do not append overlapping intervals. Keep a stable surrogate version key based on business ID and source event identity.
6. Use dbt snapshots only for optional auditing, not authoritative reconstruction of unseen CDC history.

## 2.4 Gold models
- `dim_account`, `dim_contact`, `dim_opportunity_stage`, `dim_date`; define keys and handling of deleted/unknown dimension members.
- `fct_opportunity`: one row per opportunity in current-state reporting; `fct_opportunity_line_item`: one row per line item; `agg_sales_pipeline`: document group-by grain and currency handling.
- For historical reporting, join to a dimension version whose interval contains the fact's event time; do not join historical facts blindly to today's dimension.

## 2.5 Tests and commands
```bash
cd dbt
dbt deps --target local
dbt build --target local
dbt docs generate --target local
```
Add generic tests (`unique`, `not_null`, `relationships`, `accepted_values`) and custom tests for one current row, no overlapping SCD2 intervals, complete lineage, no invented history, line-item references and stage validity.

## Acceptance
- [x] dbt build passes on a fresh DuckDB database.
- [x] Same-day multiple changes create distinct valid history intervals. Keep the existing models and tests; do not redesign CDC/SCD2 for the daily scheduling change.
- [x] Late event rebuild corrects only affected keys; rerun is idempotent.
- [x] Baseline is marked as observed state, not as full June-to-bootstrap history.
- [x] Gold row grains and fact→dimension tests pass; docs generated.

## Deliverables
`dbt/models/bronze/`, `silver/`, `gold/`, macros, tests, seeds and a local comparison report.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.
