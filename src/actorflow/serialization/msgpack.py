from __future__ import annotations

from typing import Any

from actorflow.serialization.base import Serializer
from actorflow.serialization.json import JsonSerializer


class MsgpackSerializer(Serializer):
    name = "msgpack"

    def __init__(self, *, schema_version: int = 1) -> None:
        try:
            import msgpack  # type: ignore
        except ImportError as exc:  # pragma: no cover - depends on optional dependency
            raise ImportError("msgpack support requires the optional 'msgpack' dependency") from exc
        self._msgpack = msgpack
        self.schema_version = schema_version
        self._fallback_json = JsonSerializer(schema_version=schema_version)

    def dumps(self, value: Any) -> bytes:
        json_bytes = self._fallback_json.dumps(value)
        return self._msgpack.packb(json_bytes, use_bin_type=True)

    def loads(self, payload: bytes) -> Any:
        json_bytes = self._msgpack.unpackb(payload, raw=False)
        if isinstance(json_bytes, str):
            json_bytes = json_bytes.encode("utf-8")
        return self._fallback_json.loads(json_bytes)
