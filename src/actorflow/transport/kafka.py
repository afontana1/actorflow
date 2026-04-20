from __future__ import annotations

import json
from typing import Any, Awaitable, Callable

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.base import SerializedEnvelope
from actorflow.serialization.registry import SerializerRegistry
from actorflow.transport.base import BaseTransport, DeliveryResult

KafkaProducer = Callable[[str, bytes, bytes | None], Awaitable[None] | None]


class KafkaTransport(BaseTransport):
    name = 'kafka'

    def __init__(self, *, topic_prefix: str = 'actorflow', producer: KafkaProducer | None = None, serializers: SerializerRegistry | None = None) -> None:
        self._topic_prefix = topic_prefix
        self._producer = producer
        self._serializers = serializers or SerializerRegistry()

    def topic_for(self, ref: ActorRef) -> str:
        node = ref.node_id or 'local'
        return f'{self._topic_prefix}.{node}'

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        encoded = self._serializers.encode(message)
        topic = self.topic_for(to)
        if self._producer is None:
            raise RuntimeError('KafkaTransport requires a producer callback')
        key = to.actor_id.encode('utf-8')
        maybe = self._producer(topic, encoded.payload, key)
        if hasattr(maybe, '__await__'):
            await maybe  # type: ignore[misc]
        return DeliveryResult(accepted=True, transport=self.name, details={'topic': topic, 'key': to.actor_id})

    async def consume(self, system: Any, actor_id: str, serializer_name: str, schema_version: int, payload: bytes):
        encoded = SerializedEnvelope(serializer=serializer_name, schema_version=schema_version, payload=payload)
        return await system.receive_remote_message(encoded, ActorRef(actor_id))
