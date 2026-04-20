from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class RuntimeEvent:
    event_type: str
    actor_id: str | None = None
    message_id: str | None = None
    message_type: str | None = None
    timestamp_ns: int = field(default_factory=time.time_ns)
    details: dict[str, Any] = field(default_factory=dict)


class EventStream:
    def __init__(self) -> None:
        self._events: list[RuntimeEvent] = []

    def emit(self, event: RuntimeEvent) -> None:
        self._events.append(event)

    def list_events(self) -> list[RuntimeEvent]:
        return list(self._events)
