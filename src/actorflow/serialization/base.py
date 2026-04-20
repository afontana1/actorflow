from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class SerializedEnvelope:
    serializer: str
    schema_version: int
    payload: bytes


class Serializer(Protocol):
    name: str
    schema_version: int

    def dumps(self, value: Any) -> bytes: ...
    def loads(self, payload: bytes) -> Any: ...
