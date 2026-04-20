from __future__ import annotations

import json
from typing import Any, Awaitable, Callable

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.base import SerializedEnvelope
from actorflow.serialization.registry import SerializerRegistry
from actorflow.transport.base import BaseTransport, DeliveryResult

RedisPublisher = Callable[[str, bytes], Awaitable[None] | None]


class RedisTransport(BaseTransport):
    name = 'redis'

    def __init__(self, *, channel_prefix: str = 'actorflow', publisher: RedisPublisher | None = None, serializers: SerializerRegistry | None = None) -> None:
        self._channel_prefix = channel_prefix
        self._publisher = publisher
        self._serializers = serializers or SerializerRegistry()

    def channel_for(self, ref: ActorRef) -> str:
        node = ref.node_id or 'local'
        return f'{self._channel_prefix}:{node}:{ref.actor_id}'

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        encoded = self._serializers.encode(message)
        channel = self.channel_for(to)
        if self._publisher is None:
            raise RuntimeError('RedisTransport requires an async or sync publisher callback')
        maybe = self._publisher(channel, encoded.payload)
        if hasattr(maybe, '__await__'):
            await maybe  # type: ignore[misc]
        return DeliveryResult(accepted=True, transport=self.name, details={'channel': channel})

    async def consume(self, system: Any, actor_id: str, serializer_name: str, schema_version: int, payload: bytes):
        encoded = SerializedEnvelope(serializer=serializer_name, schema_version=schema_version, payload=payload)
        return await system.receive_remote_message(encoded, ActorRef(actor_id))
