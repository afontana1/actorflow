from __future__ import annotations

import asyncio
from multiprocessing import Queue
from typing import Any

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.registry import SerializerRegistry
from actorflow.transport.base import BaseTransport, DeliveryResult, TransportError


class MultiprocessingTransport(BaseTransport):
    """Single-host process bridge using multiprocessing queues.

    This adapter is intentionally local-first: it serializes envelopes and moves
    them through a process-safe queue. A host process can pump the queue back
    into an ActorSystem via ``drain_once`` or ``start_consumer``.
    """

    name = "multiprocessing"

    def __init__(self, *, queue: Queue | None = None, serializers: SerializerRegistry | None = None) -> None:
        self._queue = queue or Queue()
        self._serializers = serializers or SerializerRegistry()
        self._consumer_task: asyncio.Task[None] | None = None

    @property
    def queue(self) -> Queue:
        return self._queue

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        encoded = self._serializers.encode(message)
        self._queue.put((to.actor_id, encoded.serializer, encoded.schema_version, encoded.payload))
        return DeliveryResult(accepted=True, transport=self.name, details={"actor_id": to.actor_id})

    async def drain_once(self, system: Any) -> bool:
        if self._queue.empty():
            return False
        actor_id, serializer_name, schema_version, payload = self._queue.get_nowait()
        encoded = self._serializers.encode({}, serializer=serializer_name)
        encoded = type(encoded)(serializer=serializer_name, schema_version=schema_version, payload=payload)
        message = self._serializers.decode(encoded)
        if not isinstance(message, MessageEnvelope):
            raise TransportError("decoded multiprocessing payload was not a MessageEnvelope")
        await system.send(ActorRef(actor_id), message)
        return True

    async def start_consumer(self, system: Any, *, poll_interval_seconds: float = 0.01) -> None:
        if self._consumer_task is not None:
            return

        async def _consume() -> None:
            while True:
                drained = await self.drain_once(system)
                await asyncio.sleep(0 if drained else poll_interval_seconds)

        self._consumer_task = asyncio.create_task(_consume())

    async def stop(self, system: Any) -> None:
        if self._consumer_task is not None:
            self._consumer_task.cancel()
            try:
                await self._consumer_task
            except asyncio.CancelledError:
                pass
            self._consumer_task = None
