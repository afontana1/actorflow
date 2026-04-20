from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Protocol


@dataclass(frozen=True, slots=True)
class SnapshotRecord:
    actor_id: str
    version: int
    state: Mapping[str, Any]
    metadata: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class EventRecord:
    stream: str
    sequence: int
    event_type: str
    payload: Mapping[str, Any]
    metadata: Mapping[str, Any]


class SnapshotStore(Protocol):
    async def save(self, snapshot: SnapshotRecord) -> None: ...
    async def latest(self, actor_id: str) -> SnapshotRecord | None: ...
    async def history(self, actor_id: str) -> tuple[SnapshotRecord, ...]: ...


class EventStore(Protocol):
    async def append(self, stream: str, event_type: str, payload: Mapping[str, Any], *, metadata: Mapping[str, Any] | None = None) -> EventRecord: ...
    async def load_stream(self, stream: str, *, from_sequence: int = 1) -> tuple[EventRecord, ...]: ...
    async def latest_sequence(self, stream: str) -> int: ...
