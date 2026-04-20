from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ActorRef:
    actor_id: str
    node_id: str | None = None
    transport: str | None = None

    def is_remote_for(self, local_node_id: str | None) -> bool:
        return self.node_id is not None and self.node_id != local_node_id

    def with_transport(self, transport: str) -> "ActorRef":
        return ActorRef(actor_id=self.actor_id, node_id=self.node_id, transport=transport)

    def __str__(self) -> str:
        if self.node_id:
            return f"{self.node_id}/{self.actor_id}"
        return self.actor_id
