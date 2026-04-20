from __future__ import annotations

import asyncio
from typing import Any

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.registry import SerializerRegistry
from actorflow.transport.base import BaseTransport, DeliveryResult, TransportError


class InMemoryTransportHub:
    def __init__(self) -> None:
        self._systems: dict[str, Any] = {}

    def register(self, node_id: str, system: Any) -> None:
        self._systems[node_id] = system

    def unregister(self, node_id: str) -> None:
        self._systems.pop(node_id, None)

    def get(self, node_id: str) -> Any:
        try:
            return self._systems[node_id]
        except KeyError as exc:
            raise TransportError(f"unknown remote node: {node_id}") from exc


class LocalTransport(BaseTransport):
    name = 'local'

    def __init__(self, *, hub: InMemoryTransportHub | None = None, serializers: SerializerRegistry | None = None, max_retries: int = 0, retry_delay_seconds: float = 0.0) -> None:
        self._hub = hub or InMemoryTransportHub()
        self._serializers = serializers or SerializerRegistry()
        self._max_retries = max_retries
        self._retry_delay_seconds = retry_delay_seconds

    @property
    def hub(self) -> InMemoryTransportHub:
        return self._hub

    async def start(self, system: Any) -> None:
        if system.node_id is not None:
            self._hub.register(system.node_id, system)

    async def stop(self, system: Any) -> None:
        if system.node_id is not None:
            self._hub.unregister(system.node_id)

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        if to.node_id is None:
            raise TransportError('local transport requires a remote ActorRef with node_id')
        last_exc: Exception | None = None
        for attempt in range(1, self._max_retries + 2):
            try:
                target = self._hub.get(to.node_id)
                serialized = self._serializers.encode(message)
                result = await target.receive_remote_message(serialized, to)
                return DeliveryResult(
                    accepted=result.accepted,
                    transport=self.name,
                    details={'node_id': to.node_id, **(result.details or {})},
                    acknowledged=result.acknowledged,
                    duplicate=result.duplicate,
                    attempts=attempt,
                    ack_id=result.ack_id,
                )
            except Exception as exc:
                last_exc = exc
                if attempt > self._max_retries:
                    break
                if self._retry_delay_seconds > 0:
                    await asyncio.sleep(self._retry_delay_seconds)
        raise TransportError(f'remote delivery failed after {self._max_retries + 1} attempts') from last_exc
