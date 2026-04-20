from __future__ import annotations

import json
from pathlib import Path

from actorflow.state.base import SnapshotRecord
from actorflow.state.memory import InMemorySnapshotStore


class FileSnapshotStore(InMemorySnapshotStore):
    def __init__(self, root: str | Path) -> None:
        super().__init__()
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)

    def _path_for(self, actor_id: str) -> Path:
        safe = actor_id.replace("/", "_")
        return self._root / f"{safe}.snapshots.jsonl"

    async def save(self, snapshot: SnapshotRecord) -> None:
        await super().save(snapshot)
        row = {
            "actor_id": snapshot.actor_id,
            "version": snapshot.version,
            "state": dict(snapshot.state),
            "metadata": dict(snapshot.metadata),
        }
        with self._path_for(snapshot.actor_id).open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(row, sort_keys=True) + "\n")

    async def latest(self, actor_id: str) -> SnapshotRecord | None:
        memory_item = await super().latest(actor_id)
        if memory_item is not None:
            return memory_item
        path = self._path_for(actor_id)
        if not path.exists():
            return None
        last_line = None
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    last_line = line
        if last_line is None:
            return None
        payload = json.loads(last_line)
        record = SnapshotRecord(
            actor_id=payload["actor_id"],
            version=payload["version"],
            state=payload.get("state", {}),
            metadata=payload.get("metadata", {}),
        )
        await super().save(record)
        return record

    async def history(self, actor_id: str) -> tuple[SnapshotRecord, ...]:
        path = self._path_for(actor_id)
        if path.exists() and not self._items.get(actor_id):
            with path.open("r", encoding="utf-8") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    payload = json.loads(line)
                    await super().save(
                        SnapshotRecord(
                            actor_id=payload["actor_id"],
                            version=payload["version"],
                            state=payload.get("state", {}),
                            metadata=payload.get("metadata", {}),
                        )
                    )
        return await super().history(actor_id)
