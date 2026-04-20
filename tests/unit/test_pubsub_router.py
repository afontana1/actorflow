import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem


class Collector(BaseActor):
    def __init__(self) -> None:
        self.items: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)


def test_publish_delivers_to_subscribers() -> None:
    async def run() -> None:
        system = ActorSystem()
        actor = Collector()
        ref = await system.spawn(actor, name="subscriber")
        await system.subscribe("topic", ref)
        await system.publish("topic", MessageEnvelope.make("event"))
        assert actor.items == ["event"]

    asyncio.run(run())
