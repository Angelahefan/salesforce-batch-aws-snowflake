# Phase 5 — Optional real Salesforce Bulk initial load and CDC adapter


**Status (2026-12-15): Dormant optional extension.** Adapter code written and fixture-tested (`07de2b4`, 68 tests total) but **no real Salesforce org will be used**; simulator is the source (ADR-014). Do not claim real Salesforce integration.
**Goal:** Replace simulator source without changing S3/RAW/dbt contracts. Start only if an appropriate Salesforce org is available.

## 5.1 Org and capability check
1. Create/use a Salesforce Developer Edition org; verify API access, object/field permissions and CDC feature availability.
2. Confirm CDC support **individually** for Account, Contact, Opportunity and OpportunityLineItem; do not assume line-item support. Record unsupported objects and keep simulator source for them.
3. Enable CDC for supported entities and test a small manual UI mutation. Store credentials/tokens in secrets.

## 5.2 Full-load source adapter
1. Implement Bulk API 2.0 query (or supported alternative) for `SystemModstamp >= INITIAL_LOAD_CUTOFF`, default `2026-06-01T00:00:00Z`; include required fields.
2. Fetch referenced parent/lookup rows even when older than cutoff; tag `scope_reason`; preserve fact population rules.
3. Write immutable snapshots and metadata to S3, then load `RAW.INITIAL_SNAPSHOT`. Do not claim to recover all changes since June.

## 5.3 Capture-before-snapshot bootstrap
1. Establish a durable Pub/Sub API capture boundary and persist incoming events to S3 **before** starting the snapshot.
2. Complete multi-object snapshot, reconcile CDC overlap and re-query changed IDs where consistent ordering cannot be proven.
3. Verify continuity and snapshot counts before marking bootstrap ready. If replay retention is exceeded, halt completeness claims and resnapshot.

## 5.4 CDC adapter
1. Subscribe to supported change-event channels; parse ChangeEventHeader and map to canonical envelope. Preserve opaque replay tokens exactly; do not increment or compare them numerically.
2. Implement partial UPDATE semantics, DELETE/UNDELETE and source-specific ordering; capture transaction metadata when available.
3. Store resume token only after corresponding events are durably landed; track stream health and last successful capture.
4. Real production-style capture must be continuous or frequent enough to stay within event retention; **a single one-shot Lambda is not a continuous subscriber**. Choose a tested runtime/schedule and document reconnection, token expiry and resnapshot.

## 5.5 Verification
- Create Account and Opportunity; update Opportunity stage twice; clear a nullable field; delete and restore a Contact where supported.
- Trace Salesforce UI → S3 event → RAW → Silver SCD1/SCD2 → Gold; compare expected fields and timestamps.
- Disconnect subscriber, reconnect from saved token, and test expired-token recovery with resnapshot procedure.

## Acceptance
- [ ] Supported UI changes appear in Gold after the next daily scheduled
      build (EventBridge/Lambda landing 13:00 + GitHub Actions COPY/dbt
      13:37 Australia/Sydney, ADR-013/ADR-016; Airflow is local only).
- [ ] Partial updates, deletion, replay, and bootstrap overlap are correct.
- [ ] Simulator can be switched off for supported objects with no downstream schema change.
- [ ] Limitations and API/operating costs are documented.

## Deliverables
Salesforce source adapter, API/bootstrap runbook, event samples (sanitized), integration tests and end-to-end trace.

## Working rules
- Architecture baseline: `docs/architecture.md` (2026-12-15). Change architecture first if an implementation decision conflicts.
- Configuration: `initial_load_cutoff=2026-06-01T00:00:00Z` (UTC, configurable); `SystemModstamp` means created **or** modified since cutoff. Parent rows may be older.
- No credentials in Git; use environment variables or secrets. Every step ends with tests, evidence, and a small commit.
- Do not invent pre-bootstrap SCD2 versions. A baseline snapshot is not a historical event stream.
