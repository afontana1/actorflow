from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable, Mapping, MutableMapping

from actorflow.state.base import EventRecord
from actorflow.state.memory import InMemoryEventStore

Reducer = Callable[[MutableMapping[str, Any], EventRecord], MutableMapping[str, Any] | None]


class FileEventStore(InMemoryEventStore):
    def __init__(self, root: str | Path) -> None:
        super().__init__()
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)

    def _path_for(self, stream: str) -> Path:
        safe = stream.replace("/", "_")
        return self._root / f"{safe}.events.jsonl"

    async def append(self, stream: str, event_type: str, payload: Mapping[str, Any], *, metadata: Mapping[str, Any] | None = None) -> EventRecord:
        record = await super().append(stream, event_type, dict(payload), metadata=dict(metadata or {}))
        with self._path_for(stream).open("a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "stream": record.stream,
                        "sequence": record.sequence,
                        "event_type": record.event_type,
                        "payload": dict(record.payload),
                        "metadata": dict(record.metadata),
                    },
                    sort_keys=True,
                )
                + "\n"
            )
        return record

    async def load_stream(self, stream: str, *, from_sequence: int = 1) -> tuple[EventRecord, ...]:
        if not self._streams.get(stream):
            path = self._path_for(stream)
            if path.exists():
                with path.open("r", encoding="utf-8") as fh:
                    for line in fh:
                        if not line.strip():
                            continue
                        payload = json.loads(line)
                        self._streams[stream].append(
                            EventRecord(
                                stream=payload["stream"],
                                sequence=payload["sequence"],
                                event_type=payload["event_type"],
                                payload=payload.get("payload", {}),
                                metadata=payload.get("metadata", {}),
                            )
                        )
        return await super().load_stream(stream, from_sequence=from_sequence)


class EventSourcedState:
    def __init__(self, stream: str, event_store: InMemoryEventStore | FileEventStore, reducer: Reducer, *, initial_state: Mapping[str, Any] | None = None) -> None:
        self.stream = stream
        self.event_store = event_store
        self.reducer = reducer
        self.initial_state = dict(initial_state or {})

    async def append(self, event_type: str, payload: Mapping[str, Any], *, metadata: Mapping[str, Any] | None = None) -> EventRecord:
        return await self.event_store.append(self.stream, event_type, dict(payload), metadata=dict(metadata or {}))

    async def rehydrate(self) -> dict[str, Any]:
        state: MutableMapping[str, Any] = dict(self.initial_state)
        for event in await self.event_store.load_stream(self.stream):
            next_state = self.reducer(state, event)
            if next_state is not None:
                state = next_state
        return dict(state)
