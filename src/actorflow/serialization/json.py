from __future__ import annotations

import json
from dataclasses import asdict, is_dataclass
from typing import Any

from actorflow.core.message import MessageEnvelope
from actorflow.serialization.base import Serializer
from actorflow.serialization.schema import SchemaRegistry


class JsonSerializer(Serializer):
    name = "json"

    def __init__(self, *, schema_version: int = 1, schema_registry: SchemaRegistry | None = None) -> None:
        self.schema_version = schema_version
        self._schema_registry = schema_registry or SchemaRegistry()

    def dumps(self, value: Any) -> bytes:
        return json.dumps(self._normalize(value), separators=(",", ":"), sort_keys=True).encode("utf-8")

    def loads(self, payload: bytes) -> Any:
        raw = json.loads(payload.decode("utf-8"))
        if isinstance(raw, dict) and raw.get("__actorflow_type__") == "MessageEnvelope":
            message_type = str(raw["message_type"])
            message_headers = raw.get("headers") or {}
            payload_value = raw.get("payload")
            payload_version = int(message_headers.get("schema_version", 1))
            if isinstance(payload_value, dict):
                payload_value = self._schema_registry.upgrade(
                    message_type,
                    payload_version,
                    payload_value,
                    target_version=self.schema_version,
                )
            return MessageEnvelope(
                message_id=str(raw["message_id"]),
                message_type=message_type,
                payload=payload_value,
                sender=raw.get("sender"),
                recipient=raw.get("recipient"),
                correlation_id=raw.get("correlation_id"),
                causation_id=raw.get("causation_id"),
                reply_to=raw.get("reply_to"),
                priority=int(raw.get("priority", 0)),
                timestamp_ns=int(raw.get("timestamp_ns", 0)),
                headers=message_headers,
            )
        return raw

    def _normalize(self, value: Any) -> Any:
        if isinstance(value, MessageEnvelope):
            return {
                "__actorflow_type__": "MessageEnvelope",
                "message_id": value.message_id,
                "message_type": value.message_type,
                "payload": self._normalize(value.payload),
                "sender": value.sender,
                "recipient": value.recipient,
                "correlation_id": value.correlation_id,
                "causation_id": value.causation_id,
                "reply_to": value.reply_to,
                "priority": value.priority,
                "timestamp_ns": value.timestamp_ns,
                "headers": dict(value.headers),
            }
        if is_dataclass(value):
            return {"__dataclass__": type(value).__name__, "value": asdict(value)}
        if isinstance(value, dict):
            return {str(k): self._normalize(v) for k, v in value.items()}
        if isinstance(value, (list, tuple, set)):
            return [self._normalize(v) for v in value]
        return value
