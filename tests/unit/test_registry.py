from actorflow.core.actor import BaseActor
from actorflow.core.context import ActorContext
from actorflow.core.ref import ActorRef
from actorflow.mailbox.fifo import FifoMailbox
from actorflow.runtime.cell import ActorCell
from actorflow.runtime.registry import InMemoryRegistry


class NoopActor(BaseActor):
    async def on_receive(self, ctx, msg):
        return None


def test_registry_add_and_get() -> None:
    registry = InMemoryRegistry()
    ref = ActorRef("a1")
    cell = ActorCell(ref=ref, actor=NoopActor(), context=ActorContext(system=None, self_ref=ref), mailbox=FifoMailbox())  # type: ignore[arg-type]
    registry.add(cell)
    assert registry.get(ref) is cell
