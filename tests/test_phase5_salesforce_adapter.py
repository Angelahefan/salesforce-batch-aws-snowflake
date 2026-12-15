"""Phase 5 Salesforce adapter tests with recorded-shape fixtures.

No org, no network: CDC messages mirror the decoded Pub/Sub Avro shape,
REST runs against a fake transport. Covers all change types,
changedFields partial semantics, delete/undelete, replay gap/resync,
snapshot SOQL cutoff + closure, pagination, and OAuth config.
"""

from __future__ import annotations

import pytest

from ingestion.events import ChangeType, apply_event
from ingestion.salesforce_cdc import (
    ReplayTracker,
    SalesforceCdcError,
    map_change_event,
)
from ingestion.salesforce_pubsub import (
    CHANNELS,
    VERIFY_IN_ORG,
    MockSubscriptionClient,
    SubscriptionMessage,
    consume,
)
from ingestion.salesforce_rest import (
    SalesforceConfig,
    SalesforceRestClient,
    SalesforceRestError,
    closure_soql,
    snapshot_soql,
)

COMMIT_MS = 1782900000000  # 2026-07-01T10:00:00Z


def header(entity="Opportunity", change="UPDATE", record_ids=("006AAA",),
           changed=("StageName",), sequence=2, **extra):
    base = {
        "entityName": entity,
        "recordIds": list(record_ids),
        "changeType": change,
        "changedFields": list(changed),
        "changeOrigin": "com/salesforce/api/soap/60.0;client=fixture",
        "transactionKey": "txn-0001",
        "sequenceNumber": sequence,
        "commitTimestamp": COMMIT_MS,
        "commitUser": "005AAA",
        "commitNumber": 987654,
    }
    base.update(extra)
    return base


# ---------------------------------------------------------------- CDC map
def test_create_maps_full_row_and_metadata():
    message = {
        "ChangeEventHeader": header(
            entity="Account", change="CREATE", record_ids=["001AAA"],
            changed=[], sequence=1),
        "Name": "June Ventures", "Industry": "Technology",
        "BillingCountry": "Australia", "AnnualRevenue": 500000.0,
        "CreatedDate": "2026-07-01T10:00:00.000+0000",
        "SystemModstamp": "2026-07-01T10:00:00.000+0000",
        "IsDeleted": False, "UnmodelledField__c": "dropped",
    }
    batch = map_change_event(message, replay_id=b"\x01\x02")
    assert not batch.resync_required
    (event,) = batch.events
    assert event.source == "salesforce"
    assert event.change_type is ChangeType.CREATE
    assert event.commit_timestamp == "2026-07-01T10:00:00Z"
    assert event.replay_id == "0102"  # opaque bytes hex-encoded verbatim
    assert event.payload["name"] == "June Ventures"
    assert event.payload["billing_country"] == "Australia"
    assert "UnmodelledField__c" not in event.payload
    assert event.payload["_sf_transaction_key"] == "txn-0001"
    assert event.payload["_sf_commit_number"] == 987654


def test_update_partial_changed_fields_only():
    # Avro record null-fills unchanged fields; only changedFields count.
    message = {
        "ChangeEventHeader": header(changed=["StageName", "Amount"]),
        "StageName": "Negotiation", "Amount": 125000.0,
        "Name": None, "Description": None, "CloseDate": None,
    }
    (event,) = map_change_event(message, replay_id=42).events
    assert event.change_type is ChangeType.UPDATE
    assert event.changed_fields == ("stage_name", "amount")
    assert event.payload["stage_name"] == "Negotiation"
    assert "name" not in event.payload       # absent = unchanged
    assert "close_date" not in event.payload
    state = apply_event(
        {"id": "006AAA", "stage_name": "Proposal", "amount": 100000.0,
         "name": "Keep Me"}, event)
    assert state["stage_name"] == "Negotiation"
    assert state["name"] == "Keep Me"


def test_update_explicit_null_clears_field():
    message = {
        "ChangeEventHeader": header(
            entity="Contact", record_ids=["003AAA"], changed=["Title"]),
        "Title": None,  # changed to null: explicit clear
    }
    (event,) = map_change_event(message, replay_id=43).events
    assert event.payload["title"] is None
    state = apply_event({"id": "003AAA", "title": "Manager"}, event)
    assert state["title"] is None


def test_delete_tombstone_and_undelete_restore():
    delete = {
        "ChangeEventHeader": header(
            entity="Contact", change="DELETE", record_ids=["003AAA"],
            changed=[]),
    }
    (event,) = map_change_event(delete, replay_id=44).events
    assert event.change_type is ChangeType.DELETE
    assert event.payload["is_deleted"] is True
    state = apply_event({"id": "003AAA", "title": "Manager"}, event)
    assert state["is_deleted"] is True
    assert state["title"] == "Manager"  # prior fields retained

    undelete = {
        "ChangeEventHeader": header(
            entity="Contact", change="UNDELETE", record_ids=["003AAA"],
            changed=[], sequence=3),
        "AccountId": "001AAA", "FirstName": "Ada", "LastName": "Example",
        "Title": "Manager", "IsDeleted": False,
    }
    (event,) = map_change_event(undelete, replay_id=45).events
    assert event.change_type is ChangeType.UNDELETE
    state = apply_event(state, event)
    assert state["is_deleted"] is False
    assert state["first_name"] == "Ada"


def test_bulk_message_one_event_per_record_id():
    message = {
        "ChangeEventHeader": header(record_ids=["006AAA", "006BBB"]),
        "StageName": "Closed Won",
    }
    batch = map_change_event(message, replay_id=46)
    assert [e.record_id for e in batch.events] == ["006AAA", "006BBB"]
    assert len({e.event_key for e in batch.events}) == 2


def test_gap_change_type_flags_resync_no_events():
    message = {"ChangeEventHeader": header(change="GAP_OVERFLOW")}
    batch = map_change_event(message, replay_id=99)
    assert batch.events == []
    assert batch.resync_required is True
    assert batch.gap_change_type == "GAP_OVERFLOW"


def test_malformed_events_rejected():
    with pytest.raises(SalesforceCdcError):
        map_change_event({"Name": "no header"})
    with pytest.raises(SalesforceCdcError):
        map_change_event({"ChangeEventHeader": header(entity="Lead")})
    with pytest.raises(SalesforceCdcError):
        map_change_event({"ChangeEventHeader": header(change="MERGE")})
    with pytest.raises(SalesforceCdcError):
        map_change_event({"ChangeEventHeader": header(record_ids=[])})


# ------------------------------------------------------------- replay/gap
def test_replay_tracker_numeric_discontinuity_flags_resync():
    tracker = ReplayTracker(last_committed=10)
    ok = map_change_event(
        {"ChangeEventHeader": header(), "StageName": "Proposal"},
        replay_id=11)
    assert tracker.observe(ok) is False
    tracker.commit()
    assert tracker.resume_token() == 11
    jumped = map_change_event(
        {"ChangeEventHeader": header(), "StageName": "Negotiation"},
        replay_id=15)  # 12-14 never seen
    assert tracker.observe(jumped) is True
    assert tracker.resync_required is True


def test_replay_tracker_opaque_tokens_never_compared():
    tracker = ReplayTracker(last_committed=b"\xff\x00")
    batch = map_change_event(
        {"ChangeEventHeader": header(), "StageName": "Proposal"},
        replay_id=b"\x00\x01")
    assert tracker.observe(batch) is False
    tracker.commit()
    assert tracker.resume_token() == b"\x00\x01"  # verbatim


def test_replay_tracker_gap_event_flags_resync():
    tracker = ReplayTracker()
    batch = map_change_event(
        {"ChangeEventHeader": header(change="GAP_UPDATE")}, replay_id=7)
    assert tracker.observe(batch) is True


# ------------------------------------------------------------------- REST
def test_snapshot_soql_cutoff_and_fields():
    soql = snapshot_soql("Opportunity", "2026-06-01T00:00:00Z")
    assert "FROM Opportunity" in soql
    assert "SystemModstamp >= 2026-06-01T00:00:00Z" in soql
    assert "StageName" in soql and "AccountId" in soql
    with pytest.raises(ValueError):
        snapshot_soql("Opportunity", "2026-06-01")  # no timezone
    with pytest.raises(SalesforceRestError):
        snapshot_soql("Lead", "2026-06-01T00:00:00Z")


def test_closure_soql_by_id():
    soql = closure_soql("Account", ["001AAA", "001BBB"])
    assert "WHERE Id IN ('001AAA', '001BBB')" in soql
    with pytest.raises(SalesforceRestError):
        closure_soql("Account", [])


def test_config_from_env_flows():
    cc = SalesforceConfig.from_env(
        {"SF_CLIENT_ID": "cid", "SF_CLIENT_SECRET": "secret"})
    assert cc.auth_flow == "client_credentials"
    jwt = SalesforceConfig.from_env({
        "SF_CLIENT_ID": "cid", "SF_USERNAME": "a@b.test",
        "SF_JWT_PRIVATE_KEY": "-----BEGIN PRIVATE KEY-----"})
    assert jwt.auth_flow == "jwt_bearer"
    with pytest.raises(SalesforceRestError):
        SalesforceConfig.from_env({})
    with pytest.raises(SalesforceRestError):
        SalesforceConfig.from_env({"SF_CLIENT_ID": "cid"})


class FakeTransport:
    """Scripted (status, payload) responses keyed by URL fragment."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def __call__(self, method, url, headers, body):
        self.calls.append((method, url, headers, body))
        for fragment, response in self.routes:
            if fragment in url:
                return response
        raise AssertionError(f"unexpected URL: {url}")


def _client(transport):
    config = SalesforceConfig(client_id="cid", client_secret="secret")
    return SalesforceRestClient(config, transport=transport)


TOKEN = (200, {"access_token": "tok",
               "instance_url": "https://example.my.salesforce.com"})


def test_query_all_paginates():
    transport = FakeTransport([
        ("/oauth2/token", TOKEN),
        ("query/?q=", (200, {
            "done": False, "nextRecordsUrl": "/services/data/v60.0/query/01g-2000",
            "records": [{"attributes": {}, "Id": "001AAA"}]})),
        ("query/01g-2000", (200, {
            "done": True, "records": [{"attributes": {}, "Id": "001BBB"}]})),
    ])
    records = _client(transport).query_all("SELECT Id FROM Account")
    assert [r["Id"] for r in records] == ["001AAA", "001BBB"]
    assert all("attributes" not in r for r in records)


def test_fetch_snapshot_cutoff_plus_closure():
    def page(records):
        return (200, {"done": True, "records": records})

    transport = FakeTransport([
        ("/oauth2/token", TOKEN),
        # Closure query for the old parent account (Id IN ...).
        ("Id%20IN", page([{
            "Id": "001OLD", "Name": "Old Parent Pty",
            "SystemModstamp": "2026-03-01T00:00:00.000+0000"}])),
        ("FROM%20OpportunityLineItem", page([{
            "Id": "00kAAA", "OpportunityId": "006AAA", "Quantity": 2.0,
            "UnitPrice": 50.0, "TotalPrice": 100.0,
            "SystemModstamp": "2026-07-01T10:00:00.000+0000"}])),
        ("FROM%20Opportunity", page([{
            "Id": "006AAA", "AccountId": "001OLD", "StageName": "Proposal",
            "Amount": 100000.0,
            "SystemModstamp": "2026-07-01T10:00:00.000+0000"}])),
        ("FROM%20Contact", page([])),
        ("FROM%20Account", page([])),  # old parent not in cutoff scope
    ])
    entities = _client(transport).fetch_snapshot("2026-06-01T00:00:00Z")
    by_key = {(e["object_name"], e["id"]): e for e in entities}
    assert by_key[("Opportunity", "006AAA")]["scope_reason"] == "CUTOFF"
    assert by_key[("OpportunityLineItem", "00kAAA")]["scope_reason"] == "CUTOFF"
    parent = by_key[("Account", "001OLD")]
    assert parent["scope_reason"] == "RELATIONSHIP_CLOSURE"
    assert parent["name"] == "Old Parent Pty"
    # Every snapshot query carried the cutoff filter.
    snapshot_calls = [url for _, url, _, _ in transport.calls
                      if "WHERE%20SystemModstamp" in url]
    assert len(snapshot_calls) == 4


def test_auth_failure_raises():
    transport = FakeTransport([
        ("/oauth2/token", (400, {"error": "invalid_client"}))])
    with pytest.raises(SalesforceRestError):
        _client(transport).query_all("SELECT Id FROM Account")


def test_jwt_flow_requires_injected_signer():
    config = SalesforceConfig(client_id="cid", username="a@b.test",
                              jwt_private_key="pem")
    client = SalesforceRestClient(config, transport=FakeTransport([]))
    with pytest.raises(SalesforceRestError, match="signer"):
        client.authenticate()
    signed = SalesforceRestClient(
        config,
        transport=FakeTransport([("/oauth2/token", TOKEN)]),
        signer=lambda data, pem: b"signature")
    signed.authenticate()
    assert signed._access_token == "tok"


# ----------------------------------------------------------------- pub/sub
def test_channels_and_verify_list():
    assert CHANNELS["Account"] == "/data/AccountChangeEvent"
    assert CHANNELS["OpportunityLineItem"] == \
        "/data/OpportunityLineItemChangeEvent"
    assert "OpportunityLineItem" in VERIFY_IN_ORG


def _messages():
    return [
        SubscriptionMessage(
            channel=CHANNELS["Opportunity"],
            payload={"ChangeEventHeader": header(sequence=1),
                     "StageName": "Proposal"},
            replay_id=1),
        SubscriptionMessage(
            channel=CHANNELS["Opportunity"],
            payload={"ChangeEventHeader": header(sequence=2),
                     "StageName": "Negotiation"},
            replay_id=2),
        SubscriptionMessage(
            channel=CHANNELS["Account"],
            payload={"ChangeEventHeader": header(
                entity="Account", change="CREATE", record_ids=["001AAA"],
                changed=[], sequence=1), "Name": "June Ventures"},
            replay_id=3),
    ]


def test_mock_subscription_consume_and_resume():
    client = MockSubscriptionClient(messages=_messages())
    tracker = ReplayTracker()
    batches = consume(client, CHANNELS["Opportunity"], tracker,
                      max_events=1)
    assert len(batches) == 1
    tracker.commit()
    assert tracker.resume_token() == 1
    # Reconnect resumes strictly after the committed token.
    batches = consume(client, CHANNELS["Opportunity"], tracker)
    assert len(batches) == 1
    assert batches[0].events[0].payload["stage_name"] == "Negotiation"
    client.close()
    with pytest.raises(RuntimeError):
        list(client.subscribe(CHANNELS["Account"]))


def test_mock_subscription_drop_then_resume_no_loss():
    client = MockSubscriptionClient(messages=_messages(), fail_after=1)
    tracker = ReplayTracker()
    with pytest.raises(ConnectionError):
        consume(client, CHANNELS["Opportunity"], tracker)
    # First message was observed but not committed before the drop in
    # this drain model; committing only after landing keeps it safe.
    assert tracker.resume_token() is None
    client.fail_after = None
    batches = consume(client, CHANNELS["Opportunity"], tracker)
    assert [b.replay_id for b in batches] == [1, 2]
