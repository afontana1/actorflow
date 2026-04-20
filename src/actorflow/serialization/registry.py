from __future__ import annotations

from typing import Any

from actorflow.serialization.base import SerializedEnvelope, Serializer
from actorflow.serialization.json import JsonSerializer


class SerializerRegistry:
    def __init__(self) -> None:
        self._serializers: dict[str, Serializer] = {}
        self.register(JsonSerializer())

    def register(self, serializer: Serializer) -> None:
        self._serializers[serializer.name] = serializer

    def get(self, name: str) -> Serializer:
        try:
            return self._serializers[name]
        except KeyError as exc:
            raise KeyError(f"unknown serializer: {name}") from exc

    def encode(self, value: Any, *, serializer: str = "json") -> SerializedEnvelope:
        codec = self.get(serializer)
        return SerializedEnvelope(serializer=codec.name, schema_version=codec.schema_version, payload=codec.dumps(value))

    def decode(self, envelope: SerializedEnvelope) -> Any:
        codec = self.get(envelope.serializer)
        return codec.loads(envelope.payload)
