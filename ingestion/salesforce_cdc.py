"""Phase 5 adapter: Salesforce CDC change events -> canonical envelope.

Maps a decoded Salesforce Change Data Capture event (Pub/Sub API Avro
record decoded to a dict, or Streaming API JSON) into
:class:`ingestion.events.CdcEvent` without changing any downstream
S3/RAW/dbt contract (architecture §3.2, phase plan §5.4).

Salesforce event shape (recorded-shape fixtures in tests)::

    {
      "ChangeEventHeader": {
        "entityName": "Opportunity",
        "recordIds": ["006..."],
        "changeType": "UPDATE",
        "changedFields": ["StageName", "Amount"],
        "changeOrigin": "com/salesforce/api/soap/60.0;client=...",
        "transactionKey": "00000000-...",
        "sequenceNumber": 2,
        "commitTimestamp": 1780000000000,   # epoch milliseconds
        "commitUser": "005...",
        "commitNumber": 123456789
      },
      "StageName": "Negotiation",
      "Amount": 125000.0,
      "Description": null        # not in changedFields -> unchanged
    }

Partial UPDATE semantics: the payload of a real UPDATE is sparse in
meaning even when the transport record carries every field (Avro records
null-fill unchanged fields). Only fields named in ``changedFields`` are
copied into the canonical payload, so *absent = unchanged* and
*present-with-None = explicitly cleared* survive exactly as
:func:`ingestion.events.apply_event` expects.

Replay IDs are **opaque resume tokens** (architecture §3.2): they are
persisted and handed back verbatim, never incremented or compared
arithmetically. Continuity loss is signalled by Salesforce itself via
``GAP_*`` change types; those set a resync flag instead of producing
events. The one exception is a purely numeric token stream (CometD /
test fixtures), where a discontinuity is also flagged -- see
:class:`ReplayTracker`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from ingestion.events import OBJECTS, CdcEvent, ChangeType, format_ts

SOURCE = "salesforce"

# Salesforce API field name -> canonical payload field (snake_case, the
# names the simulator emits and dbt Bronze extracts). Fields not listed
# here are dropped from the canonical payload: downstream contracts only
# carry modelled fields. Extend deliberately, with a dbt change.
OBJECT_FIELDS: dict[str, dict[str, str]] = {
    "Account": {
        "Id": "id",
        "Name": "name",
        "Industry": "industry",
        "BillingCountry": "billing_country",
        "AnnualRevenue": "annual_revenue",
        "CreatedDate": "created_date",
        "SystemModstamp": "system_modstamp",
        "IsDeleted": "is_deleted",
    },
    "Contact": {
        "Id": "id",
        "AccountId": "account_id",
        "FirstName": "first_name",
        "LastName": "last_name",
        "Email": "email",
        "Title": "title",
        "CreatedDate": "created_date",
        "SystemModstamp": "system_modstamp",
        "IsDeleted": "is_deleted",
    },
    "Opportunity": {
        "Id": "id",
        "AccountId": "account_id",
        "OwnerId": "owner_id",
        "Name": "name",
        "StageName": "stage_name",
        "Amount": "amount",
        "Probability": "probability",
        "CloseDate": "close_date",
        "IsClosed": "is_closed",
        "IsWon": "is_won",
        "CreatedDate": "created_date",
        "SystemModstamp": "system_modstamp",
        "IsDeleted": "is_deleted",
    },
    "OpportunityLineItem": {
        "Id": "id",
        "OpportunityId": "opportunity_id",
        "Product2Id": "product2_id",
        "Name": "name",
        "Quantity": "quantity",
        "UnitPrice": "unit_price",
        "TotalPrice": "total_price",
        "CreatedDate": "created_date",
        "SystemModstamp": "system_modstamp",
        "IsDeleted": "is_deleted",
    },
}

# Relationship closure parents, canonical FK names (mirrors
# bootstrap.snapshot.PARENTS): child -> (parent object, fk field).
PARENTS: dict[str, tuple[str, str]] = {
    "Contact": ("Account", "account_id"),
    "Opportunity": ("Account", "account_id"),
    "OpportunityLineItem": ("Opportunity", "opportunity_id"),
}

GAP_CHANGE_TYPES = frozenset({
    "GAP_CREATE", "GAP_UPDATE", "GAP_DELETE", "GAP_UNDELETE",
    "GAP_OVERFLOW",
})


class SalesforceCdcError(ValueError):
    """Malformed or unsupported Salesforce CDC event."""


@dataclass
class MappedBatch:
    """Result of mapping one transport message.

    One Salesforce message can name several ``recordIds`` (bulk change);
    each becomes its own canonical event sharing header metadata.
    ``resync_required`` is set on GAP_* notifications: continuity cannot
    be proven, so bootstrap/reconciliation must run before publishing
    as complete (architecture §4.2 step 6). GAP messages yield no events.
    """

    events: list[CdcEvent] = field(default_factory=list)
    resync_required: bool = False
    gap_change_type: str | None = None
    replay_id: int | str | bytes | None = None


def _commit_timestamp_iso(value: Any) -> str:
    """commitTimestamp is epoch milliseconds; accept ISO strings too."""
    if isinstance(value, (int, float)):
        return format_ts(datetime.fromtimestamp(value / 1000, tz=UTC))
    if isinstance(value, str) and value.strip():
        text = value.strip()
        # Salesforce REST timestamps look like 2026-07-01T10:00:00.000+0000
        if len(text) > 5 and text[-5] in "+-" and text[-3] != ":":
            text = text[:-2] + ":" + text[-2:]
        return format_ts(datetime.fromisoformat(text))
    raise SalesforceCdcError(f"unusable commitTimestamp: {value!r}")


def _canonical_payload(
    object_name: str,
    record: dict[str, Any],
    change_type: ChangeType,
    changed_fields: list[str],
) -> tuple[dict[str, Any], tuple[str, ...]]:
    """Build canonical payload + canonical changed_fields.

    CREATE/UNDELETE carry the full modelled row. UPDATE copies only
    ``changedFields`` (present-None = cleared). DELETE is a tombstone:
    Salesforce sends no field values, so the payload is just the id and
    ``is_deleted``; prior state is retained downstream.
    """
    field_map = OBJECT_FIELDS[object_name]
    if change_type is ChangeType.DELETE:
        return {"is_deleted": True}, ("is_deleted",)
    if change_type is ChangeType.UPDATE:
        payload: dict[str, Any] = {}
        canonical_changed: list[str] = []
        for api_name in changed_fields:
            canonical = field_map.get(api_name)
            if canonical is None or canonical == "id":
                continue  # unmodelled field: not part of the contract
            # Key present even when None: explicit clear. A changedField
            # missing from the record body is treated as cleared too --
            # Salesforce lists it because it changed to null.
            payload[canonical] = record.get(api_name)
            canonical_changed.append(canonical)
        return payload, tuple(canonical_changed)
    # CREATE / UNDELETE: full row of modelled fields present in record.
    payload = {
        canonical: record[api_name]
        for api_name, canonical in field_map.items()
        if api_name in record and canonical != "id"
    }
    if change_type is ChangeType.UNDELETE:
        payload.setdefault("is_deleted", False)
    return payload, tuple(sorted(payload))


def map_change_event(
    message: dict[str, Any],
    replay_id: int | str | bytes | None = None,
) -> MappedBatch:
    """Map one decoded Salesforce CDC message to canonical events.

    ``message`` is the event body (ChangeEventHeader + entity fields);
    ``replay_id`` is the transport resume token for this message
    (Pub/Sub ``replay_id`` bytes, or CometD replayId), stored verbatim
    on every event it produced. Raises :class:`SalesforceCdcError` on
    malformed headers or objects outside the modelled set.
    """
    header = message.get("ChangeEventHeader")
    if not isinstance(header, dict):
        raise SalesforceCdcError("missing ChangeEventHeader")
    object_name = header.get("entityName")
    if object_name not in OBJECTS:
        raise SalesforceCdcError(f"unsupported entityName: {object_name!r}")
    raw_change_type = str(header.get("changeType", "")).upper()
    if raw_change_type in GAP_CHANGE_TYPES:
        return MappedBatch(
            resync_required=True,
            gap_change_type=raw_change_type,
            replay_id=replay_id,
        )
    try:
        change_type = ChangeType(raw_change_type)
    except ValueError as exc:
        raise SalesforceCdcError(
            f"unsupported changeType: {raw_change_type!r}") from exc
    record_ids = header.get("recordIds") or []
    if not record_ids:
        raise SalesforceCdcError("ChangeEventHeader.recordIds is empty")
    commit_timestamp = _commit_timestamp_iso(header.get("commitTimestamp"))
    sequence_number = int(header.get("sequenceNumber") or 1)
    changed_fields = list(header.get("changedFields") or [])

    payload, canonical_changed = _canonical_payload(
        object_name, message, change_type, changed_fields)
    # Transaction metadata rides in the payload under _sf_ keys: the
    # envelope has no slot for it, dbt typed views ignore unknown keys,
    # and RAW keeps it for audit/ordering forensics.
    for header_key, payload_key in (
        ("transactionKey", "_sf_transaction_key"),
        ("commitNumber", "_sf_commit_number"),
        ("commitUser", "_sf_commit_user"),
        ("changeOrigin", "_sf_change_origin"),
    ):
        if header.get(header_key) is not None:
            payload[payload_key] = header[header_key]

    events = [
        CdcEvent(
            source=SOURCE,
            object_name=object_name,
            record_id=str(record_id),
            change_type=change_type,
            commit_timestamp=commit_timestamp,
            sequence_number=sequence_number,
            changed_fields=canonical_changed,
            # Opaque token verbatim; bytes are hex-encoded only because
            # the envelope/Parquet column is textual -- decode on resume.
            replay_id=(replay_id.hex() if isinstance(replay_id, bytes)
                       else replay_id if replay_id is not None else ""),
            payload=dict(payload),
        )
        for record_id in record_ids
    ]
    return MappedBatch(events=events, replay_id=replay_id)


class ReplayTracker:
    """Resume-token bookkeeping for one subscription channel.

    Tokens are opaque: the tracker stores the last durably-landed token
    and hands it back for resubscription, nothing more. Two continuity
    signals set ``resync_required``:

    * a ``GAP_*`` change type reported by Salesforce (authoritative);
    * a discontinuity in a purely numeric token stream (CometD-style
      replayId or fixtures) -- detected, never "repaired" by arithmetic.

    Opaque (bytes/str) tokens are never compared numerically, per
    architecture §3.2. The token advances only via :meth:`commit`,
    which callers invoke after events are durably landed (§5.4.3).
    """

    def __init__(self, last_committed: int | str | bytes | None = None):
        self.last_committed = last_committed
        self.resync_required = False
        self._pending: int | str | bytes | None = None

    def observe(self, batch: MappedBatch) -> bool:
        """Check a received batch; returns True if resync is required."""
        if batch.resync_required:
            self.resync_required = True
        token = batch.replay_id
        if (isinstance(token, int)
                and isinstance(self.last_committed, int)
                and token > self.last_committed + 1):
            self.resync_required = True  # numeric discontinuity
        if token is not None:
            self._pending = token
        return self.resync_required

    def commit(self) -> int | str | bytes | None:
        """Advance the resume token after durable landing."""
        if self._pending is not None:
            self.last_committed = self._pending
            self._pending = None
        return self.last_committed

    def resume_token(self) -> int | str | bytes | None:
        """Token to resubscribe from; None means 'latest' (new capture)."""
        return self.last_committed
