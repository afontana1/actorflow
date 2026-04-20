from __future__ import annotations

from collections import defaultdict
from dataclasses import replace
from typing import Any

from actorflow.state.base import EventRecord, SnapshotRecord


class InMemorySnapshotStore:
    def __init__(self) -> None:
        self._items: dict[str, list[SnapshotRecord]] = defaultdict(list)

    async def save(self, snapshot: SnapshotRecord) -> None:
        self._items[snapshot.actor_id].append(replace(snapshot, state=dict(snapshot.state), metadata=dict(snapshot.metadata)))

    async def latest(self, actor_id: str) -> SnapshotRecord | None:
        items = self._items.get(actor_id)
        return items[-1] if items else None

    async def history(self, actor_id: str) -> tuple[SnapshotRecord, ...]:
        return tuple(self._items.get(actor_id, ()))


class InMemoryEventStore:
    def __init__(self) -> None:
        self._streams: dict[str, list[EventRecord]] = defaultdict(list)

    async def append(self, stream: str, event_type: str, payload: dict[str, Any], *, metadata: dict[str, Any] | None = None) -> EventRecord:
        sequence = len(self._streams[stream]) + 1
        record = EventRecord(stream=stream, sequence=sequence, event_type=event_type, payload=dict(payload), metadata=dict(metadata or {}))
        self._streams[stream].append(record)
        return record

    async def load_stream(self, stream: str, *, from_sequence: int = 1) -> tuple[EventRecord, ...]:
        return tuple(record for record in self._streams.get(stream, ()) if record.sequence >= from_sequence)

    async def latest_sequence(self, stream: str) -> int:
        items = self._streams.get(stream)
        return items[-1].sequence if items else 0
