from __future__ import annotations

from collections import defaultdict

from actorflow.core.ref import ActorRef


class SupervisionTree:
    def __init__(self) -> None:
        self._children: dict[str, set[str]] = defaultdict(set)
        self._parents: dict[str, str] = {}

    def add(self, ref: ActorRef, parent: ActorRef | None = None) -> None:
        if parent is None:
            return
        self._children[parent.actor_id].add(ref.actor_id)
        self._parents[ref.actor_id] = parent.actor_id

    def parent_of(self, ref: ActorRef) -> ActorRef | None:
        parent_id = self._parents.get(ref.actor_id)
        return ActorRef(parent_id) if parent_id is not None else None

    def children_of(self, ref: ActorRef) -> list[ActorRef]:
        return [ActorRef(actor_id) for actor_id in sorted(self._children.get(ref.actor_id, set()))]

    def remove(self, ref: ActorRef) -> None:
        parent_id = self._parents.pop(ref.actor_id, None)
        if parent_id is not None:
            self._children[parent_id].discard(ref.actor_id)
        for child_id in list(self._children.pop(ref.actor_id, set())):
            self._parents.pop(child_id, None)
