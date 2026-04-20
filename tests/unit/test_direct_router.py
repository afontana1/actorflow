import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem


class Collector(BaseActor):
    def __init__(self) -> None:
        self.items: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)


def test_actor_system_send_routes_to_actor() -> None:
    async def run() -> None:
        system = ActorSystem()
        actor = Collector()
        ref = await system.spawn(actor, name="collector")
        await system.send(ref, MessageEnvelope.make("x"))
        assert actor.items == ["x"]

    asyncio.run(run())
