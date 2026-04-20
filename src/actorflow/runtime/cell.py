from dataclasses import dataclass, field
from typing import Any, Callable

from actorflow.core.actor import Actor
from actorflow.core.context import ActorContext
from actorflow.core.ref import ActorRef
from actorflow.mailbox.base import Mailbox
from actorflow.state.base import EventStore, SnapshotStore


@dataclass(slots=True)
class ActorCell:
    ref: ActorRef
    actor: Actor
    context: ActorContext
    mailbox: Mailbox[Any]
    actor_factory: Callable[[], Actor] = field(repr=False, default=lambda: None)  # type: ignore[return-value]
    processing: bool = False
    topics: set[str] = field(default_factory=set)
    restart_count: int = 0
    snapshot_store: SnapshotStore | None = None
    event_store: EventStore | None = None
