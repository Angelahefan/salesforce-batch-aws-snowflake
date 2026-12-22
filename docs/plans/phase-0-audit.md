> Historical audit (2026-12-15). Later ADR-013 through ADR-016 supersede its former MWAA, Terraform-out-of-scope, and CI-only assumptions. Original findings below are preserved verbatim as the 2026-12-15 snapshot: paths named here (e.g. `sql/snowflake_raw_setup.sql`, `requirements-dev.txt`, `.claude/*`) may since have been deleted or replaced, and the unchecked boxes are the audit-time TODO list, not current open work.

# Phase 0 Audit — salesforce-batch-aws-snowflake (2026-12-15)


**Status (2026-12-15): Complete.** Findings acted on in Phases 1–3; retained as the audit record.
Baseline: `docs/architecture.md` (revised 2026-12-15). Repo state at audit:
single commit `5862963` ("new update"), 99 tracked files, plus untracked
`docs/architecture.md` + `docs/plans/` (new baseline, not yet pushed).
Classification key: **keep** = reuse as-is/minor edits · **rewrite** =
replace implementation, keep intent · **archive/delete** = remove from the
active design (legacy scheduler archived in Phase 3 per plan, not deleted
immediately).

## Verdict summary

The skeleton is directionally right (simulator → checkpointed CDC extract →
Hive Parquet → DuckDB/Snowflake RAW → dbt staging latest-state → Kimball
marts) but almost every layer needs rewrite against the baseline: no
canonical event envelope (INSERT not CREATE, no sequence_number /
changed_fields / event_key / source), unseeded random mutations with no
stage progression or UNDELETE, no initial-load/bootstrap or cutoff, no
manifests or dual checkpoints, dbt Silver is latest-state only (no
event-derived SCD2; snapshots observe state), Gold missing `dim_date` and
`agg_sales_pipeline`, legacy Astronomer/Cosmos DAGs and Terraform +
CloudFront are out of scope, and tracked binary state (`*.duckdb`, logs)
must leave Git. No committed credentials found (see §3).

## 1. Inventory and classification

### Simulator
| Path | Current purpose | Class | Target phase | Reason |
|---|---|---|---|---|
| `salesforce_simulator/generator.py` (34 lines) | Seeds 25 accounts/contacts/opps/line items; `mutate()` = 8 amount updates, 3 opp inserts, 2 contact soft-deletes; emits full-row payload events | rewrite | 1 | Unseeded `random` (not reproducible per logical date), no stage progression/rename/title-change/UNDELETE, change types INSERT/UPDATE/DELETE not CREATE/…/UNDELETE, no cutoff-straddling population |
| `salesforce_simulator/database.py` | SQLite state + `cdc_event` table (replay_id autoincrement) | rewrite | 1 | Keep SQLite concept; schema lacks envelope fields (sequence_number, changed_fields, event_key, source, commit_timestamp) and bootstrap snapshot state |
| `salesforce_simulator/__init__.py` | Package marker | keep | 1 | — |

### Ingestion
| Path | Current purpose | Class | Target phase | Reason |
|---|---|---|---|---|
| `ingestion/cdc_extract.py` (237 lines) | Per-object replay_id checkpoint, Hive-partitioned Parquet, checkpoint advanced only after write succeeds | rewrite | 1, 3 | Good checkpoint-after-write instinct; but batch_id is random UUID suffix (not deterministic), no manifest/checksum, no event_key dedup contract, no bootstrap snapshot path |
| `ingestion/storage.py` | local/S3 put/get abstraction, AES256 on upload | keep (extend) | 3 | Sound seam; add manifest publish, versioning-aware writes, lock/CAS in Phase 3 |
| `ingestion/config.py` | Env-var config (backend, bucket, prefix, region ap-southeast-2) | keep (extend) | 1 | Add `initial_load_cutoff`, `SOURCE_MODE`; prefix default `raw/salesforce` must align to architecture `salesforce-cdc/` layout |
| `ingestion/local_warehouse_loader.py` | Loads landed Parquet into DuckDB raw | rewrite | 1–2 | Local equivalent of RAW load; must also load initial snapshot separately (`INITIAL_SNAPSHOT` vs `CDC_EVENTS`) |
| `ingestion/snowflake_loader.py` | COPY INTO per-object `<OBJ>_CDC` tables from stage + LOAD_AUDIT | rewrite | 4 | Architecture wants single append-only `RAW.CDC_EVENTS` (VARIANT payload) + `RAW.INITIAL_SNAPSHOT`, separate load watermark; current per-object typed tables predate that |
| `ingestion/reconciliation.py` (4 lines) | Raises if any object rows < 0 | rewrite | 1, 3 | Placeholder; real recon = extracted/landed/loaded/unique counts, checkpoint before/after, overlap checks |
| `ingestion/__init__.py` | Package marker | keep | 1 | — |
| `run_local_pipeline.py` | init → mutate → extract → reconcile → DuckDB load → dbt deps/build (local) | rewrite | 1–2 | Useful entrypoint shape; must gain logical-date/seed args, bootstrap step, deterministic rerun |

### dbt
| Path | Current purpose | Class | Target phase | Reason |
|---|---|---|---|---|
| `dbt/models/bronze/brz_*.sql` (4) + `bronze_sources.yml` | Typed views over raw CDC tables | rewrite | 2 | Rebuild over canonical envelope + snapshot source; add envelope validation |
| `dbt/models/silver/stg_salesforce__*.sql` (4) + `silver_models.yml` | Latest event per key via `row_number()` | rewrite | 2 | Latest-state only; baseline needs ordered event application, partial-UPDATE patching, SCD1 current + event-derived SCD2 history, baseline provenance |
| `dbt/models/gold/dim_account.sql`, `dim_contact.sql`, `dim_opportunity_stage.sql` | Kimball dims (table) | rewrite | 2 | Keep model names/grain intent; rebuild on new Silver, deleted/unknown-member handling |
| `dbt/models/gold/fct_opportunity.sql`, `fct_opportunity_line_item.sql` | Incremental merge facts | rewrite | 2 | Keep incremental-merge pattern; re-grain on event-derived Silver |
| (missing) `dim_date`, `agg_sales_pipeline` | — | create | 2 | Required by architecture §6.3, absent today |
| `dbt/models/gold/gold_models.yml`, `opportunity_stage_mapping.yml` | Tests (unique/not_null/relationships/accepted values present) | keep (extend) | 2 | Test style is right; add SCD2 interval + freshness + CDC consistency tests |
| `dbt/seeds/opportunity_stage_mapping.csv` | Stage mapping seed | keep | 2 | Reuse |
| `dbt/snapshots/salesforce_{account,contact}_snapshot.sql` + yml | dbt snapshot, timestamp strategy on system_modstamp, invalidate_hard_deletes | archive (supplementary only) | 2 | Architecture ADR-009: snapshots observe state, cannot reconstruct event history; keep at most as audit, not authoritative SCD2. Also only 2 of 4 objects |
| `dbt/macros/apply_pii_mask.sql` | PII masking macro | keep (review) | 2/4 | Harmless; verify it is actually referenced |
| `dbt/dbt_project.yml`, `packages.yml` (dbt_utils), `package-lock.yml` | Project config | keep (extend) | 2 | Add bronze/silver/gold schema config per baseline |
| `dbt/profiles.yml` | local DuckDB + dev/staging/prod Snowflake targets, all env_var | rewrite | 2, 4 | Env-var only (good); prod uses `SALESFORCE_COMPUTE_MEDIUM`, staging SMALL — baseline is X-Small only, auto-suspend 60s; drop/cap larger warehouses |
| `dbt/README.md` | Notes on retained original structure | rewrite | 2 | Describes pre-baseline design |
| `dbt/models/gold/salesforce_gold_layer_design.md` | Gold design notes | archive | 2 | Superseded by architecture §6.3 |
| `dbt/.user.yml` | dbt local user id | delete (untrack) | 0 | Local state, should not be in Git |

### SQL / Snowflake setup
| Path | Current purpose | Class | Target phase | Reason |
|---|---|---|---|---|
| `sql/snowflake_raw_setup.sql` | RAW schema, parquet format, storage integration + stage (placeholder ARN/bucket), 4 typed `<OBJ>_CDC` tables, LOAD_AUDIT | rewrite | 4 | Needs `RAW.CDC_EVENTS` + `RAW.INITIAL_SNAPSHOT`, BRONZE/SILVER/GOLD/OPS schemas, X-Small warehouse auto-suspend 60s, resource monitor |

### Tests
| Path | Current purpose | Class | Target phase | Reason |
|---|---|---|---|---|
| `tests/test_cdc.py` (228 lines) | Hive partition + checkpoint, update/insert/delete events exist | rewrite (extend) | 1 | Keep checkpoint/partition assertions; add envelope, partial UPDATE, UNDELETE, duplicates, out-of-order, deterministic rerun, cutoff/closure, overlap |
| `tests/test_local_e2e.py` | Runs local pipeline subprocess, checks DuckDB | keep (extend) | 1–2 | Good e2e shape; extend assertions to SCD1/SCD2 + deleted-contact semantics |

### Legacy orchestration (dbt-dags/)
| Path | Current purpose | Class | Target phase | Reason |
|---|---|---|---|---|
| `dbt-dags/dags/salesforce_cdc_ingestion_dag.py` | Hourly ingestion DAG | archive | 3 | Legacy Astronomer/Cosmos; replaced by `dags/salesforce_cdc_daily.py` + bootstrap DAG on MWAA Serverless |
| `dbt-dags/dags/transformation_dag.py`, `elementary_dag.py`, `load_audit_dag.py`, `dbt_command_dag.py` | Cosmos dbt / Elementary / audit DAGs, hardcoded `/usr/local/airflow/...` paths | archive | 3 | Same; Elementary observability not in baseline |
| `dbt-dags/Dockerfile`, `docker-compose.override.yml`, `requirements.txt`, `packages.txt`, `.astro/*` | Astronomer project scaffolding | archive | 3 | Local Airflow will be plain Docker Compose per architecture §7/§9 |

### CI/CD
| Path | Current purpose | Class | Target phase | Reason |
|---|---|---|---|---|
| `.github/workflows/pr_checks.yml` | pytest, local DuckDB e2e, dbt parse/compile/clone/run changed models vs staging Snowflake | rewrite | 3 | Baseline CI = ruff + pytest + dbt-duckdb only; staging Snowflake in PR checks burns trial credits and needs secrets |
| `.github/workflows/deploy_main.yml` | Daily cron 13:00 UTC: pytest → Snowflake load → dbt snapshot/build prod → docs to S3/CloudFront | rewrite | 3–4 | Architecture: Actions is CI only, Airflow owns scheduling; remove cron deploy + CloudFront docs publish |
| `.github/actions/dbt-ci-init/action.yml`, `.github/pull_request_template.md` | CI helper / PR template | keep (review) | 3 | Reuse if still fits simplified CI |

### Terraform (out of scope per architecture §13)
| Path | Current purpose | Class | Target phase | Reason |
|---|---|---|---|---|
| `terraform/aws/*` (s3, iam, cloudfront, providers, variables, outputs, tfvars.example) | RAW bucket, GitHub OIDC, CloudFront dbt-docs hosting | archive | 3 | IaC explicitly out of scope; S3/IAM set up manually + runbook. CloudFront docs hosting not in baseline |
| `terraform/snowflake/*` (databases, warehouses XSMALL–XLARGE, roles, grants, users, masking) | Snowflake RBAC/warehouses via Terraform | archive | 4 | Same; also 5 warehouse sizes contradict X-Small-only cost rule. Named analyst users (gina/vicient/derek) are inherited template artefacts |
| `terraform/README.md` | Terraform notes | archive | 3 | With the above |

### Docs and misc
| Path | Current purpose | Class | Target phase | Reason |
|---|---|---|---|---|
| `docs/architecture.md`, `docs/plans/*` | New baseline + phase plans | keep | 0 | Approved 2026-12-15; push pending |
| `docs/ARTICLE.md`, `cicd.md`, `dbt_docs.md`, `infrastructure.md`, `local-development.md`, `observability.md` | Describe pre-baseline design (Skytrax origin, Terraform, CloudFront, Astronomer, Elementary) | archive/rewrite | 0–3 | Contradict baseline; replace with runbook as phases land, do not leave as current truth |
| `README.md` | Local/production flow summary | rewrite | 0 | Update to baseline phases + architecture link (Phase 0 step 6) |
| `.claude/CLAUDE.md`, `.claude/agents/*`, `.claude/docs/star_schema_visual.md` | AI-agent instructions from previous build ("preserve existing architecture", "never advance checkpoints before Snowflake load") | rewrite/delete | 0 | Instructions conflict with new baseline (dual checkpoints, rewrite mandate); update or remove so future agents don't follow stale rules |
| `schema.txt` | Leftover `fct_review` schema from Skytrax template | delete | 0 | Dead artefact, unrelated domain |
| `.env.example` | Placeholders for storage/Snowflake vars | keep (extend) | 0–1 | Add `INITIAL_LOAD_CUTOFF`, `SOURCE_MODE`, `S3_BUCKET`; Snowflake values are placeholders (verified) |
| `.gitignore` | venv, pycache, `.env`, tfstate, dbt target | keep (extend) | 0 | Missing `*.duckdb`, SQLite state, generated Parquet, `logs/` — hence tracked binaries below |
| `requirements.txt` | boto3/numpy/pandas/pyarrow/pytest/duckdb/dbt/snowflake/sqlfluff, range-pinned | keep (tighten) | 0 | Split runtime/dev properly, pin direct deps, add ruff; Python version undeclared (workflows use 3.12) |
| `requirements-dev.txt` | `-r requirements.txt` + ipykernel | rewrite | 0 | Dev deps (pytest/ruff) currently in runtime file |
| `data/warehouse.duckdb` (4.7 MB), `warehouse.duckdb`, `logs/dbt.log` | Tracked local state/logs | delete (untrack) | 0 | Binary state in Git; violates Phase 0 acceptance "no local state files tracked" |

## 2. Gaps vs baseline (nothing exists yet for)

- Canonical CDC envelope + `event_key`; partial-UPDATE patch semantics.
- `initial_load_cutoff` config, scoped snapshot, relationship closure,
  `scope_reason`, bootstrap overlap reconciliation, `history_origin` /
  `history_complete_from` provenance.
- Manifests, dual (extract vs load) checkpoints, single-writer lock.
- Event-derived SCD2 history models; `dim_date`; `agg_sales_pipeline`.
- `dags/` (bootstrap + daily), root `docker-compose.yml`, MWAA Serverless
  deployment, Lambda runner.
- OPS reconciliation table; freshness/CDC consistency dbt tests.
- `bootstrap/` package.

## 3. Secrets / credentials check

- **No committed credentials found.** `dbt/profiles.yml` password lines all
  use `env_var(...)`; `.env.example` Snowflake values are placeholders;
  workflows reference `secrets.*`; Terraform passwords are sensitive
  variables, no `terraform.tfvars` present (only `.example`).
- Caveats: `.env.example` contains a real-looking bucket name and role name
  (identifiers, not secrets — still, replace with placeholders on rewrite);
  tracked `data/warehouse.duckdb` may contain simulated contact emails
  (`@example.test`, synthetic) — untrack regardless.

## 4. Baseline test evidence (honest status)

- **Tests NOT run green.** Attempted venv install of minimal deps
  (pytest/pandas/pyarrow/duckdb/boto3) on 2026-12-15; failed with
  `OSError: [Errno 28] No space left on device` in the audit environment,
  so pytest/dbt/ruff results are **unverified**, not passing.
- What was verified: all Python sources compile (`python3 -m compileall`
  on simulator/ingestion/tests/dags — OK, Python 3.12.3).
- Angela reports the simulator version ran locally before; Snowflake side
  has no run evidence in repo (single commit, placeholder stage/ARN).

## 5. Risks

1. **Stale instructions**: `.claude/CLAUDE.md` + old docs assert the old
   architecture; an agent/human following them will fight the rewrite.
   Fix in Phase 0 before Phase 1 code.
2. **Tracked binaries**: duckdb files will keep bloating history until
   untracked + gitignored.
3. **Cost traps inherited**: prod MEDIUM warehouse, 5 Terraform warehouse
   sizes, daily cron deploy to Snowflake, PR checks against staging
   Snowflake — all must be disabled before any Snowflake trial starts.
4. **Snapshot-as-SCD2 misconception**: existing snapshots look like SCD2
   but cannot recover unobserved versions (ADR-009); don't let Phase 2
   quietly reuse them as authoritative history.
5. **Checkpoint semantics conflict**: old rule "never advance before
   Snowflake load" vs baseline dual checkpoints (ADR-008) — extract
   checkpoint advances on durable S3 manifest, load watermark separate.

## 6. Phase 1 entry checklist

- [ ] Push `docs/architecture.md` + `docs/plans/` (incl. this audit) to GitHub.
- [ ] Untrack `data/warehouse.duckdb`, `warehouse.duckdb`, `logs/dbt.log`,
      `dbt/.user.yml`; extend `.gitignore` (`*.duckdb`, `*.db` state,
      `local_s3/`, generated Parquet, `logs/`).
- [ ] Delete `schema.txt`; archive or rewrite `.claude/*` and stale `docs/*.md`.
- [ ] Declare Python 3.12 (`.python-version`/`pyproject.toml`), split
      requirements runtime/dev, add ruff config; verify clean-clone install.
- [ ] Extend `.env.example`: `INITIAL_LOAD_CUTOFF=2026-06-01T00:00:00Z`,
      `SOURCE_MODE=simulator`, `S3_BUCKET` placeholder.
- [ ] Rewrite README to baseline (phases + architecture link).
- [ ] Run existing pytest once deps install (record result honestly);
      then start Phase 1 envelope + simulator rewrite.
- [ ] Confirm Snowflake trial NOT registered yet (Phase 3 gate).
