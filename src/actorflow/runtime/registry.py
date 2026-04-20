from actorflow.core.ref import ActorRef
from actorflow.exceptions import ActorNotFoundError
from actorflow.runtime.cell import ActorCell


class InMemoryRegistry:
    def __init__(self) -> None:
        self._cells: dict[str, ActorCell] = {}

    def add(self, cell: ActorCell) -> None:
        self._cells[cell.ref.actor_id] = cell

    def get(self, ref: ActorRef) -> ActorCell:
        try:
            return self._cells[ref.actor_id]
        except KeyError as exc:
            raise ActorNotFoundError(ref.actor_id) from exc

    def remove(self, ref: ActorRef) -> None:
        self._cells.pop(ref.actor_id, None)

    def contains(self, ref: ActorRef) -> bool:
        return ref.actor_id in self._cells

    def all_refs(self) -> list[ActorRef]:
        return [cell.ref for cell in self._cells.values()]
