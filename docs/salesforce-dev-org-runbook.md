# Salesforce Developer Edition org runbook (Phase 5)

Status: PREPARED, no org yet. Adapter code is in
`ingestion/salesforce_cdc.py` (CDC mapping), `ingestion/salesforce_rest.py`
(OAuth + SOQL snapshot) and `ingestion/salesforce_pubsub.py` (Pub/Sub
subscription interface + mock). Start only when an org is available
(phase plan §5.1); simulator remains the source until then.

Cost: **free**. Developer Edition orgs cost nothing and include API
access and Change Data Capture. No credit card. Limits that matter:
small storage/record caps, daily API request allocation, CDC event
retention 72 hours on standard channels, org expires after prolonged
inactivity (log in periodically).

## 1. Sign up for a Developer Edition org

1. Go to developer.salesforce.com → Sign Up → Developer Edition.
2. Use a unique username (it becomes the org login, email-shaped but
   not a real mailbox, e.g. `angela.cdc@devorg.example`).
3. Verify via the email link, set password, log in to Lightning.
4. Note the My Domain URL (Setup → My Domain), e.g.
   `https://<domain>.develop.my.salesforce.com` — needed for the
   client-credentials OAuth flow and as the REST instance URL.
5. Seed a few Accounts / Contacts / Opportunities / line items,
   including one old Account referenced by a new Opportunity (closure
   test) and records straddling `initial_load_cutoff`
   (default `2026-06-01T00:00:00Z`).

## 2. Verify CDC support per object (do not assume)

Setup → Integrations → Change Data Capture. The entity list shows which
objects can be selected. Confirm **individually**:

- [ ] Account
- [ ] Contact
- [ ] Opportunity
- [ ] OpportunityLineItem — **must verify in this org**; if it is not
      offered, keep the simulator source for line items and record the
      limitation (architecture §3.2, plan §5.1.2).

Select each supported entity and Save. Enabling CDC creates the
`/data/<Object>ChangeEvent` channels (and `/data/ChangeEvents` for all).

## 3. Connected App for API access

Setup → App Manager → New Connected App:

1. Enable OAuth Settings. Callback URL: `http://localhost:1717/OauthRedirect`
   (placeholder; server flows below don't use it).
2. OAuth scopes: `api`, `refresh_token` (and `offline_access` if shown).
3. For **client credentials** (simplest for this pipeline):
   - Manage → Edit Policies → Client Credentials Flow: enable, set
     **Run As** to your admin user.
   - Requires My Domain (step 1.4).
   - Consumer Key/Secret go to env `SF_CLIENT_ID` / `SF_CLIENT_SECRET`.
4. For **JWT bearer** (no secret at rest):
   - Generate an RSA keypair + self-signed cert, upload cert to the
     Connected App (Use digital signatures), pre-authorize your user
     (Manage → Permitted Users: admin approved; assign profile).
   - Env: `SF_CLIENT_ID`, `SF_USERNAME`, `SF_JWT_PRIVATE_KEY_PATH`.
     The adapter needs an injected RS256 signer (stdlib cannot sign);
     add `cryptography` to the deployment image when wiring this up.
5. Never commit credentials; env vars / secrets manager only.

Env summary: `SF_CLIENT_ID`, plus `SF_CLIENT_SECRET` **or**
`SF_USERNAME` + `SF_JWT_PRIVATE_KEY[_PATH]`; optional `SF_LOGIN_URL`
(default `https://login.salesforce.com`), `SF_API_VERSION`
(default `v60.0`).

## 4. Smoke-test REST snapshot before CDC

1. Authenticate and run one SOQL query per object, e.g.
   `SELECT Id, SystemModstamp FROM Opportunity
    WHERE SystemModstamp >= 2026-06-01T00:00:00Z`.
2. Confirm field-level security exposes every field in
   `ingestion/salesforce_cdc.py: OBJECT_FIELDS` for the run-as user.
3. `SalesforceRestClient.fetch_snapshot(cutoff)` should return CUTOFF
   rows plus RELATIONSHIP_CLOSURE parents; compare counts to the UI.

## 5. Wire the Pub/Sub subscription (gRPC)

The interface is `ingestion/salesforce_pubsub.py: SubscriptionClient`;
the mock covers tests. Real implementation checklist:

- [ ] Add `grpcio` + generated `salesforce.rpc` stubs (Pub/Sub API
      proto from Salesforce) to the deployment image.
- [ ] Endpoint `api.pubsub.salesforce.com:7443`, TLS; metadata headers
      `accesstoken`, `instanceurl`, `tenantid` (org ID) from OAuth.
- [ ] `GetTopic` for `/data/ChangeEvents` (or per-object channels),
      decode Avro payloads with the returned schema.
- [ ] `Subscribe` with replay preset: LATEST for a new capture
      boundary, CUSTOM + stored opaque token to resume. Never do
      arithmetic on tokens.
- [ ] Flow control: send `FetchRequest` acknowledgements; persist the
      resume token **only after** events are durably landed in S3.
- [ ] Handle `GAP_*` change types and expired-token errors as
      resync/resnapshot triggers, not silent skips.

Capture runtime decision (plan §5.4.4): a one-shot daily Lambda is
**not** a continuous subscriber. With 72-hour retention, either run a
frequent poller that resubscribes from the stored token well inside
retention, or a small always-on subscriber. Document the choice,
reconnection behaviour, and token-expiry procedure before enabling.
Note the AWS account-plan constraint already hit with MWAA Serverless;
EventBridge → Lambda polling is the current fallback shape.

## 6. Bootstrap order (capture before snapshot)

1. Start CDC capture and persist events to S3 **before** the snapshot.
2. Run the scoped snapshot (REST/Bulk) + relationship closure.
3. Reconcile overlap: apply buffered CDC over the baseline, re-query
   changed IDs where ordering cannot be proven.
4. Only then mark bootstrap ready and switch to ongoing CDC.
5. If retention was exceeded at any point, halt completeness claims
   and resnapshot (architecture §4.2).

## 7. Verification checklist (plan §5.5)

- [ ] Create Account + Opportunity in UI → CREATE events in S3 → Gold.
- [ ] Update Opportunity stage twice → two SCD2 intervals, correct order.
- [ ] Clear a nullable field (e.g. Contact Title) → explicit-null patch,
      other fields unchanged (changedFields partial semantics).
- [ ] Delete then restore (undelete) a Contact → tombstone then active.
- [ ] Bulk-update several records → one message, multiple recordIds.
- [ ] Disconnect subscriber, reconnect from saved token → no loss/dupes
      beyond at-least-once (event_key dedupe downstream).
- [ ] Expired-token drill → GAP/resync path triggers resnapshot.
- [ ] Trace one change end to end: UI → S3 event → RAW → Silver
      SCD1/SCD2 → Gold, fields and timestamps compared.
- [ ] Simulator switched off for supported objects with no downstream
      schema change; unsupported objects documented.

## 8. Teardown / pausing

Disable CDC entities (Setup → Change Data Capture), delete or freeze
the Connected App, revoke tokens, remove env secrets. The org itself
is free to keep; log in occasionally so it does not expire.
