from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.base import SerializedEnvelope


class TransportError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class DeliveryResult:
    accepted: bool
    transport: str
    details: dict[str, Any] | None = None
    acknowledged: bool = False
    duplicate: bool = False
    attempts: int = 1
    ack_id: str | None = None


class Transport(Protocol):
    name: str

    async def start(self, system: Any) -> None: ...
    async def stop(self, system: Any) -> None: ...
    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult: ...


class BaseTransport:
    name = 'base'

    async def start(self, system: Any) -> None:
        return None

    async def stop(self, system: Any) -> None:
        return None

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class OutboundTransportMessage:
    to: ActorRef
    envelope: SerializedEnvelope
    sender_node_id: str | None = None
