"""Canonical CDC event envelope (architecture §3).

One envelope for every source adapter. Simulator replay_ids are monotonic
integers within the simulated stream; real Salesforce replay tokens are
opaque (Phase 5) and must never be treated arithmetically.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Any

SCHEMA_VERSION = 1
OBJECTS = ("Account", "Contact", "Opportunity", "OpportunityLineItem")


class ChangeType(str, Enum):
    CREATE = "CREATE"
    UPDATE = "UPDATE"
    DELETE = "DELETE"
    UNDELETE = "UNDELETE"


def parse_ts(value: str) -> datetime:
    """Parse an ISO-8601 timestamp, requiring an explicit UTC offset."""
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp must be timezone-aware: {value!r}")
    return parsed.astimezone(UTC)


def format_ts(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("timestamp must be timezone-aware")
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_event_key(
    source: str,
    object_name: str,
    record_id: str,
    commit_timestamp: str,
    sequence_number: int,
) -> str:
    """Stable identity from source coordinates; never arrival time."""
    raw = "|".join(
        [source, object_name, record_id, commit_timestamp, str(sequence_number)]
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class CdcEvent:
    source: str
    object_name: str
    record_id: str
    change_type: ChangeType
    commit_timestamp: str  # UTC ISO-8601, e.g. 2026-06-01T00:00:00Z
    sequence_number: int
    changed_fields: tuple[str, ...]
    replay_id: int | str
    payload: dict[str, Any] = field(default_factory=dict)
    schema_version: int = SCHEMA_VERSION
    event_key: str = ""

    def __post_init__(self) -> None:
        if self.object_name not in OBJECTS:
            raise ValueError(f"unknown object_name: {self.object_name!r}")
        if not self.record_id:
            raise ValueError("record_id is required")
        parse_ts(self.commit_timestamp)  # validates UTC-aware ISO format
        object.__setattr__(self, "change_type", ChangeType(self.change_type))
        object.__setattr__(self, "changed_fields", tuple(self.changed_fields))
        if not self.event_key:
            object.__setattr__(
                self,
                "event_key",
                make_event_key(
                    self.source,
                    self.object_name,
                    self.record_id,
                    self.commit_timestamp,
                    self.sequence_number,
                ),
            )

    def to_row(self) -> dict[str, Any]:
        row = asdict(self)
        row["change_type"] = self.change_type.value
        row["changed_fields"] = list(self.changed_fields)
        return row

    @classmethod
    def from_row(cls, row: dict[str, Any]) -> CdcEvent:
        data = dict(row)
        if isinstance(data.get("payload"), str):
            data["payload"] = json.loads(data["payload"])
        if isinstance(data.get("changed_fields"), str):
            data["changed_fields"] = json.loads(data["changed_fields"])
        return cls(**data)


def dedupe_events(events: Iterable[CdcEvent]) -> list[CdcEvent]:
    """Collapse at-least-once duplicates by event_key, keeping first copy."""
    seen: dict[str, CdcEvent] = {}
    for event in events:
        seen.setdefault(event.event_key, event)
    return list(seen.values())


def order_events(events: Iterable[CdcEvent]) -> list[CdcEvent]:
    """Deterministic source order for the simulator stream.

    (commit_timestamp, sequence_number) with event_key as stable tie-breaker.
    Real Salesforce ordering metadata is adapter-specific (Phase 5).
    """
    return sorted(
        dedupe_events(events),
        key=lambda e: (parse_ts(e.commit_timestamp), e.sequence_number, e.event_key),
    )


def apply_event(
    state: dict[str, Any] | None, event: CdcEvent
) -> dict[str, Any]:
    """Apply one event to materialized state for its record.

    Partial UPDATE semantics: a field absent from the payload is unchanged;
    a field present with value None is explicitly cleared. DELETE returns a
    tombstone (is_deleted=True, prior fields retained for history joins).
    UNDELETE restores the record, merging any payload fields.
    """
    current = dict(state) if state else {"id": event.record_id}
    if event.change_type is ChangeType.DELETE:
        current.update(event.payload)
        current["id"] = event.record_id
        current["is_deleted"] = True
        return current
    # CREATE / UPDATE / UNDELETE: payload fields overwrite, absent fields keep
    # prior values, explicit null clears.
    current.update(event.payload)
    current["id"] = event.record_id
    if event.change_type in (ChangeType.CREATE, ChangeType.UNDELETE):
        current["is_deleted"] = bool(event.payload.get("is_deleted", False))
    return current


def apply_events(
    baseline: dict[tuple[str, str], dict[str, Any]],
    events: Iterable[CdcEvent],
) -> dict[tuple[str, str], dict[str, Any]]:
    """Apply deduped, source-ordered events onto a baseline state mapping."""
    state = {key: dict(value) for key, value in baseline.items()}
    for event in order_events(events):
        key = (event.object_name, event.record_id)
        state[key] = apply_event(state.get(key), event)
    return state
