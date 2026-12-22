# Cross-cutting standards and runbook checklist


**Status (2026-12-22):** Standards applied across Phases 1-6. Cloud chain:
EventBridge -> Lambda -> S3 at 13:00 Australia/Sydney (ADR-013), then
GitHub Actions COPY + dbt at 13:37 Australia/Sydney (ADR-016, approved 2026-12-22,
deployed; manual dispatch verified 2026-12-22 PASS=69, genuine scheduled run pending). Simulator is the source (ADR-014); Airflow is local only.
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
4. **Snowflake COPY fails:** keep the S3 extraction checkpoint; rerun the
   `dbt-daily` workflow (`workflow_dispatch`) — the loader is idempotent and
   skips batches already `LOADED` in `OPS.BATCH_LOADS`.
5. **dbt fails:** do not publish Gold as successful; fix, then rerun the
   `dbt-daily` workflow. A missed or failed day self-heals on the next
   scheduled run because unloaded manifests are picked up automatically.
6. **Late CDC event:** identify affected keys and recompute their SCD2 histories deterministically.
7. **Salesforce replay token expires:** mark continuity unknown, stop claiming complete state, execute resnapshot + overlap reconciliation.

## Security and cost
- Use least-privilege IAM, S3 encryption/versioning, secrets manager or environment variables, and redacted logs.
- Local/CI uses DuckDB; Snowflake X-Small auto-suspends after 60 seconds.
- Snowflake credentials for the daily workflow live in GitHub Secrets
  (`SNOWFLAKE_ACCOUNT`/`SNOWFLAKE_USER`/`SNOWFLAKE_PASSWORD`); S3 access uses
  AWS OIDC (`AWS_DBT_ROLE_ARN`, least-privilege on the `salesforce-cdc/`
  prefix). No long-lived AWS keys.
- MWAA Serverless is unavailable on this Free-plan account (ADR-013) and is
  not used; do not budget for it. GitHub Actions usage depends on repository visibility, plan and runner usage; known caveats (late start, schedule disabled on inactive repos)
  are covered by idempotent rerun/self-heal (ADR-016).
- Log costs per service (Lambda, CloudWatch, S3, Snowflake); set alerts and
  record actual trial usage. Snowflake trial ends about 2027-01-14; after
  that the daily workflow will fail until the account is replaced or the
  schedule is disabled.

## Evidence and documentation
For each phase, save: command/output, test results, data counts, recovery drill, cost observations, commit hash, and one short architecture/implementation note. After Phase 4, create interview STAR examples grounded in measured outcomes.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.


### Minimal daily operations checklist
- [x] 13:37 Sydney GitHub schedule with native timezone, plus manual dispatch (manual verified 2026-12-22); actual start may be delayed.
- [ ] Check expected completed manifests once before COPY; fail immediately if incomplete. No polling or extra state table.
- [ ] Secrets at repository level; do not attach daily job to reviewer-gated `production` environment. AWS OIDC role option A selected 2026-12-22; trust uses immutable-ID `sub` locked to `main`.
- [ ] First manual smoke test: expected PASS=69, `dim_account.customer_segment`, and `SNOWFLAKE_USER` set to actual `login_name`; then one real scheduled run.
- [ ] Keep `OPS.BATCH_LOADS`; test repeat load and document partial-COPY/status failure risk.
