from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.state.base import SnapshotRecord


@dataclass(slots=True)
class ActorContext:
    system: Any
    self_ref: ActorRef
    current_message: MessageEnvelope[Any] | None = None

    @property
    def actor_id(self) -> str:
        return self.self_ref.actor_id

    async def send(self, to: ActorRef, msg: MessageEnvelope[Any]) -> None:
        await self.system.send(to, msg)

    async def publish(self, topic: str, msg: MessageEnvelope[Any]) -> None:
        await self.system.publish(topic, msg)

    async def subscribe(self, topic: str) -> None:
        await self.system.subscribe(topic, self.self_ref)

    async def send_after(self, delay_seconds: float, to: ActorRef, msg: MessageEnvelope[Any]) -> None:
        await self.system.send_after(delay_seconds, to, msg)

    async def schedule_timeout(self, delay_seconds: float, message_type: str = 'Timeout', payload: Any = None) -> None:
        await self.send_after(delay_seconds, self.self_ref, MessageEnvelope.make(payload=payload, message_type=message_type))

    async def save_snapshot(self, state: Mapping[str, Any], *, version: int = 1, metadata: Mapping[str, Any] | None = None) -> None:
        await self.system.save_actor_snapshot(self.self_ref, state, version=version, metadata=metadata)

    async def load_latest_snapshot(self) -> SnapshotRecord | None:
        return await self.system.load_actor_snapshot(self.self_ref)

    async def append_event(self, event_type: str, payload: Mapping[str, Any], *, stream: str | None = None, metadata: Mapping[str, Any] | None = None):
        return await self.system.append_actor_event(self.self_ref, event_type, payload, stream=stream, metadata=metadata)

    async def load_events(self, *, stream: str | None = None, from_sequence: int = 1):
        return await self.system.load_actor_events(self.self_ref, stream=stream, from_sequence=from_sequence)
