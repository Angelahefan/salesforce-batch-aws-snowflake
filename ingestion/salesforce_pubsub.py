"""Phase 5 subscription client interface for the Salesforce Pub/Sub API.

The real transport is gRPC (``api.pubsub.salesforce.com:7443``,
``salesforce.rpc.PubSub`` service): ``GetTopic`` -> Avro schema,
``Subscribe`` with a replay preset / opaque resume token, flow-control
acknowledgements, and ``FetchRequest`` num_requested batches. That
client needs generated protobuf stubs + ``grpcio`` in the deployment
image, so this module defines the **interface** the pipeline codes
against, plus a mock implementation for tests and local development.
Wiring the gRPC implementation is an org-available task (runbook:
``docs/salesforce-dev-org-runbook.md``); nothing downstream changes.

Channel members (standard CDC channels, one per object)::

    /data/AccountChangeEvent
    /data/ContactChangeEvent
    /data/OpportunityChangeEvent
    /data/OpportunityLineItemChangeEvent   <-- verify in org first

CDC support is per-object and must be confirmed in the actual org
(phase plan §5.1.2). OpportunityLineItem in particular must not be
assumed supported; keep the simulator source for unsupported objects.
``/data/ChangeEvents`` subscribes to all CDC-enabled objects at once
and is the usual choice once every object is verified.

Capture-runtime warning (plan §5.4.4): a one-shot daily Lambda is not
a continuous subscriber. Replay retention is finite (72 hours for CDC
on standard channels); the runtime must reconnect frequently enough --
or run continuously -- to stay inside retention, persist the resume
token only after durable landing, and resnapshot on GAP_*/expired
token. Choose and document that runtime before enabling in an org.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from ingestion.events import OBJECTS
from ingestion.salesforce_cdc import MappedBatch, ReplayTracker, map_change_event

# Standard per-object CDC channel members.
CHANNELS: dict[str, str] = {obj: f"/data/{obj}ChangeEvent" for obj in OBJECTS}
ALL_OBJECTS_CHANNEL = "/data/ChangeEvents"

# Objects whose CDC support is NOT assumed; verify in the org (§5.1.2).
VERIFY_IN_ORG = ("OpportunityLineItem",)


@dataclass
class SubscriptionMessage:
    """One transport message: decoded event body + opaque replay token."""

    channel: str
    payload: dict[str, Any]          # ChangeEventHeader + entity fields
    replay_id: int | str | bytes | None = None


@runtime_checkable
class SubscriptionClient(Protocol):
    """Interface every CDC transport (Pub/Sub gRPC, mock) implements."""

    def subscribe(
        self,
        channel: str,
        resume_token: int | str | bytes | None = None,
        max_events: int | None = None,
    ) -> Iterator[SubscriptionMessage]:
        """Yield messages from ``channel``.

        ``resume_token=None`` starts at the latest position (new capture
        boundary); a token resumes exactly after the last committed
        message. Implementations must surface GAP_* notifications as
        ordinary messages so the adapter can flag resync.
        """
        ...

    def close(self) -> None:
        """Release the subscription/connection."""
        ...


@dataclass
class MockSubscriptionClient:
    """In-memory SubscriptionClient for tests and local development.

    Replays a fixed list of recorded-shape messages, honouring the
    resume token by position (tokens in fixtures are the replay_id
    values themselves). ``fail_after`` simulates a dropped connection
    mid-stream to exercise reconnect-from-token behaviour.
    """

    messages: list[SubscriptionMessage] = field(default_factory=list)
    fail_after: int | None = None
    closed: bool = False
    subscribed_channels: list[str] = field(default_factory=list)

    def subscribe(
        self,
        channel: str,
        resume_token: int | str | bytes | None = None,
        max_events: int | None = None,
    ) -> Iterator[SubscriptionMessage]:
        if self.closed:
            raise RuntimeError("subscription client is closed")
        self.subscribed_channels.append(channel)
        pending = [m for m in self.messages if m.channel == channel]
        if resume_token is not None:
            # Resume strictly after the committed token, if present.
            for index, message in enumerate(pending):
                if message.replay_id == resume_token:
                    pending = pending[index + 1:]
                    break
        for delivered, message in enumerate(pending):
            if max_events is not None and delivered >= max_events:
                return
            if self.fail_after is not None and delivered >= self.fail_after:
                raise ConnectionError("simulated subscription drop")
            yield message

    def close(self) -> None:
        self.closed = True


def consume(
    client: SubscriptionClient,
    channel: str,
    tracker: ReplayTracker,
    max_events: int | None = None,
) -> list[MappedBatch]:
    """Drain a subscription into mapped batches, tracking continuity.

    The caller lands the events durably, then calls ``tracker.commit()``
    to advance the resume token (§5.4.3). If any batch flags
    ``resync_required``, stop publishing as complete and resnapshot.
    """
    batches: list[MappedBatch] = []
    for message in client.subscribe(
            channel, resume_token=tracker.resume_token(),
            max_events=max_events):
        batch = map_change_event(message.payload, replay_id=message.replay_id)
        tracker.observe(batch)
        batches.append(batch)
    return batches
