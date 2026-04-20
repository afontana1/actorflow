from __future__ import annotations

import asyncio
import json
from typing import Any, Awaitable, Callable
from urllib import request

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.serialization.base import SerializedEnvelope
from actorflow.serialization.registry import SerializerRegistry
from actorflow.transport.base import BaseTransport, DeliveryResult

HttpSender = Callable[[str, bytes, dict[str, str]], Awaitable[bytes | dict[str, Any] | None] | bytes | dict[str, Any] | None]


class HttpTransport(BaseTransport):
    name = 'http'

    def __init__(self, *, endpoint_resolver: Callable[[ActorRef], str], sender: HttpSender | None = None, serializers: SerializerRegistry | None = None) -> None:
        self._endpoint_resolver = endpoint_resolver
        self._sender = sender
        self._serializers = serializers or SerializerRegistry()

    async def send(self, system: Any, to: ActorRef, message: MessageEnvelope[Any]) -> DeliveryResult:
        encoded = self._serializers.encode(message)
        endpoint = self._endpoint_resolver(to)
        headers = {
            'content-type': 'application/json',
            'x-actorflow-serializer': encoded.serializer,
            'x-actorflow-schema-version': str(encoded.schema_version),
            'x-actorflow-actor-id': to.actor_id,
        }
        ack_payload = None
        if self._sender is not None:
            maybe = self._sender(endpoint, encoded.payload, headers)
            ack_payload = await maybe if asyncio.iscoroutine(maybe) else maybe
        else:
            ack_payload = await asyncio.to_thread(self._post, endpoint, encoded.payload, headers)
        details = {'endpoint': endpoint}
        acknowledged = False
        duplicate = False
        ack_id = None
        if isinstance(ack_payload, bytes):
            ack_payload = json.loads(ack_payload.decode('utf-8'))
        if isinstance(ack_payload, dict):
            details.update(ack_payload.get('details', {}))
            acknowledged = bool(ack_payload.get('acknowledged', False))
            duplicate = bool(ack_payload.get('duplicate', False))
            ack_id = ack_payload.get('ack_id')
        return DeliveryResult(accepted=True, transport=self.name, details=details, acknowledged=acknowledged, duplicate=duplicate, ack_id=ack_id)

    @staticmethod
    def _post(endpoint: str, payload: bytes, headers: dict[str, str]) -> bytes:
        req = request.Request(endpoint, data=payload, headers=headers, method='POST')
        with request.urlopen(req, timeout=5) as resp:  # pragma: no cover
            return resp.read()


class HttpTransportServerAdapter:
    def __init__(self, *, serializers: SerializerRegistry | None = None) -> None:
        self._serializers = serializers or SerializerRegistry()

    async def receive(self, system: Any, actor_id: str, serializer_name: str, schema_version: int, payload: bytes):
        encoded = SerializedEnvelope(serializer=serializer_name, schema_version=schema_version, payload=payload)
        return await system.receive_remote_message(encoded, ActorRef(actor_id))
