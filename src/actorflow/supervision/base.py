from __future__ import annotations

from dataclasses import dataclass

from actorflow.core.message import MessageEnvelope
from actorflow.runtime.cell import ActorCell


@dataclass(slots=True)
class FailureContext:
    cell: ActorCell
    error: Exception
    envelope: MessageEnvelope | None
    restart_count: int
