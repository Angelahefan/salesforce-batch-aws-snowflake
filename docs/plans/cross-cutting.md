# Cross-cutting standards and runbook checklist


**Status (2026-12-15):** Standards applied across Phases 1–5 code; cloud scheduler EventBridge → Lambda (ADR-013), simulator-as-source (ADR-014). Scheduled-run and Snowflake verification still pending.
## Data contracts and lineage
- Keep schema version, source stream identity, event key, commit timestamp, ingestion timestamp, batch ID, snapshot ID, and scope reason available for tracing.
- Maintain an explicit source-object → S3 → RAW → Bronze → Silver → Gold lineage map.

## Quality gates
- Extraction: manifest row count/checksum equals landed Parquet; simulator replay range gap-free.
- RAW: loaded file counts reconcile with manifests; duplicated event keys are measured, not silently ignored.
- Silver: at most one open SCD2 interval per business key; no overlapping intervals; active views exclude deleted records; baseline history not backdated.
- Gold: unique fact grain; valid relationships or documented unknown member; stage and amount rules tested.
- Freshness: warn 26 hours, error 50 hours for an expected daily feed; exempt intentionally idle sources and distinguish no-change from failed capture.

## Recovery playbooks
1. **Simulator task fails:** rerun same logical date; SQLite outbox and deterministic IDs prevent divergent events.
2. **S3 landing incomplete:** ignore uncommitted temp files; re-land; do not advance extract checkpoint.
3. **Manifest committed / checkpoint not advanced:** retry same range; stable batch/event IDs make it safe.
4. **Snowflake COPY fails:** keep S3 extraction checkpoint, retry load using independent load status.
5. **dbt fails:** do not publish Gold as successful; rerun affected models/tests after correction.
6. **Late CDC event:** identify affected keys and recompute their SCD2 histories deterministically.
7. **Salesforce replay token expires:** mark continuity unknown, stop claiming complete state, execute resnapshot + overlap reconciliation.

## Security and cost
- Use least-privilege IAM, S3 encryption/versioning, secrets manager or environment variables, and redacted logs.
- Local/CI uses DuckDB; Snowflake X-Small auto-suspends after 60 seconds.
- Validate MWAA Serverless availability/operator support and all runner/network charges before choosing it. Avoid always-on compute for MVP where practical; do not assert $1/month total spend.
- Log costs per service (Airflow, runner, CloudWatch, S3, Snowflake); set alerts and record actual trial usage.

## Evidence and documentation
For each phase, save: command/output, test results, data counts, recovery drill, cost observations, commit hash, and one short architecture/implementation note. After Phase 4, create interview STAR examples grounded in measured outcomes.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.
