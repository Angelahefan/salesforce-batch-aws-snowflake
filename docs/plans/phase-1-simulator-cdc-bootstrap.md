# Phase 1 — Scenario simulator, CDC extraction and local bootstrap


**Status (2026-12-15): Complete and pushed** (`0d5fffb`, 15 tests). Simulator is the permanent source per ADR-014.
**Goal:** Deterministic, replay-safe CDC and June-2026 scoped baseline without cloud services.

## 1.1 Contracts and fixtures
1. Define `ingestion/events.py` canonical event fields: `source`, `object_name`, `record_id`, `change_type`, `commit_timestamp` UTC, `sequence_number`, `changed_fields`, `replay_id`, `event_key`, `payload`, `schema_version`.
2. Define `event_key` from source stream identity and stable source event coordinates; never use arrival timestamp. Simulator replay IDs are monotonic per simulated stream; real Salesforce replay tokens remain opaque.
3. Define schemas for Account, Contact, Opportunity, OpportunityLineItem; include parent IDs, `CreatedDate`, `SystemModstamp`, deletion state and realistic opportunity stage/amount fields.
4. Test partial patch semantics: omitted field leaves old value, explicit `null` clears it, DELETE tombstones, UNDELETE restores state according to available payload.

## 1.2 Simulator
1. Implement `salesforce_simulator/scenarios.py` with seed derived from `(run_date, scenario_version)` and stable entity IDs.
2. Seed records before and after cutoff, old records modified after cutoff, and new child records with old parents.
3. Implement daily CREATE/UPDATE/DELETE/UNDELETE and multi-step stage changes; generate events with a deterministic total order.
4. Persist SQLite state and an outbox of emitted events in **one transaction**. Never advance simulated state unless emitted events are recoverable.
5. Add CLI commands: `python -m salesforce_simulator seed --as-of YYYY-MM-DD`, `python -m salesforce_simulator run --date YYYY-MM-DD` (target interfaces to implement).

## 1.3 Scoped full-load bootstrap
1. Read `INITIAL_LOAD_CUTOFF` (default `2026-06-01T00:00:00Z`); filter on simulator `system_modstamp >= cutoff`.
2. Traverse required parent relationships; label each snapshot row `CUTOFF` or `RELATIONSHIP_CLOSURE`, without automatically broadening fact population.
3. Write immutable Parquet snapshot to `bootstrap/snapshot_id=<id>/object=<obj>/` with snapshot metadata. Do **not** synthesize CREATE events.
4. Simulate CDC during the extraction window. Buffer it, reconcile changed record IDs, and apply events after the baseline in source order.
5. Assign `history_origin=INITIAL_SNAPSHOT` and baseline observed time; do not pretend to know all changes since June.

## 1.4 CDC extraction
1. Read a local per-stream checkpoint, select a bounded replay range, write Parquet to `landing/object=<obj>/run_date=<date>/batch_id=<id>/`.
2. Write atomically via temporary file then rename; advance checkpoint only after durable output. Phase 3 adds full S3 manifests, checksums, locking and alerts. The production daily job checks the existing completed manifests before COPY; no new state table is required.
3. Record counts by object/change type and checkpoint before/after; retry same range without additional unique `event_key` values.

## 1.5 Tests and failure injection
- Unit: deterministic seed; partial UPDATE null/omitted; DELETE/UNDELETE; replay duplicate; out-of-order arrival; date cutoff; relationship closure.
- Failure: crash before landing commit; crash after landing but before checkpoint; simulator state/outbox atomicity.
- End-to-end fixture: two logical days, an updated old Account, a deleted Contact, and a same-day multi-stage Opportunity.

## Acceptance
- [x] `pytest -q` and `ruff check .` pass.
- [x] Two logical days generate identical events on rerun; no new unique events on retry.
- [x] Snapshot population and parent closure match expected fixture IDs.
- [x] Contact deletion and history inputs are correct; no fabricated pre-bootstrap history.

## Deliverables
`ingestion/events.py`, simulator modules, local bootstrap/extract modules, Parquet fixtures, tests, sample reconciliation output.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.
