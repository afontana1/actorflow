from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class WorkflowCheckpoint:
    workflow_name: str
    step_name: str
    state: dict[str, Any] = field(default_factory=dict)
    completed_steps: tuple[str, ...] = field(default_factory=tuple)
    metadata: dict[str, Any] = field(default_factory=dict)


class CheckpointStore(Protocol):
    async def save(self, checkpoint: WorkflowCheckpoint) -> None: ...
    async def latest(self, workflow_name: str) -> WorkflowCheckpoint | None: ...
    async def history(self, workflow_name: str) -> tuple[WorkflowCheckpoint, ...]: ...


class InMemoryCheckpointStore:
    def __init__(self) -> None:
        self._items: dict[str, list[WorkflowCheckpoint]] = {}

    async def save(self, checkpoint: WorkflowCheckpoint) -> None:
        self._items.setdefault(checkpoint.workflow_name, []).append(
            WorkflowCheckpoint(
                workflow_name=checkpoint.workflow_name,
                step_name=checkpoint.step_name,
                state=dict(checkpoint.state),
                completed_steps=tuple(checkpoint.completed_steps),
                metadata=dict(checkpoint.metadata),
            )
        )

    async def latest(self, workflow_name: str) -> WorkflowCheckpoint | None:
        items = self._items.get(workflow_name)
        if not items:
            return None
        return items[-1]

    async def history(self, workflow_name: str) -> tuple[WorkflowCheckpoint, ...]:
        return tuple(self._items.get(workflow_name, ()))


class FileCheckpointStore(InMemoryCheckpointStore):
    def __init__(self, root: str | Path) -> None:
        super().__init__()
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)

    def _path_for(self, workflow_name: str) -> Path:
        safe = workflow_name.replace("/", "_")
        return self._root / f"{safe}.checkpoints.jsonl"

    async def save(self, checkpoint: WorkflowCheckpoint) -> None:
        await super().save(checkpoint)
        with self._path_for(checkpoint.workflow_name).open("a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {
                        "workflow_name": checkpoint.workflow_name,
                        "step_name": checkpoint.step_name,
                        "state": dict(checkpoint.state),
                        "completed_steps": list(checkpoint.completed_steps),
                        "metadata": dict(checkpoint.metadata),
                    },
                    sort_keys=True,
                )
                + "\n"
            )

    async def latest(self, workflow_name: str) -> WorkflowCheckpoint | None:
        latest = await super().latest(workflow_name)
        if latest is not None:
            return latest
        path = self._path_for(workflow_name)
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
        record = WorkflowCheckpoint(
            workflow_name=payload["workflow_name"],
            step_name=payload["step_name"],
            state=payload.get("state", {}),
            completed_steps=tuple(payload.get("completed_steps", ())),
            metadata=payload.get("metadata", {}),
        )
        await super().save(record)
        return record

    async def history(self, workflow_name: str) -> tuple[WorkflowCheckpoint, ...]:
        path = self._path_for(workflow_name)
        if path.exists() and not self._items.get(workflow_name):
            with path.open("r", encoding="utf-8") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    payload = json.loads(line)
                    await super().save(
                        WorkflowCheckpoint(
                            workflow_name=payload["workflow_name"],
                            step_name=payload["step_name"],
                            state=payload.get("state", {}),
                            completed_steps=tuple(payload.get("completed_steps", ())),
                            metadata=payload.get("metadata", {}),
                        )
                    )
        return await super().history(workflow_name)
