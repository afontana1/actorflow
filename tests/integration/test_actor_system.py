import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem


class PingActor(BaseActor):
    def __init__(self) -> None:
        self.received: list[str] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.received.append(str(msg.payload))


def test_actor_system_basic_flow() -> None:
    async def run() -> None:
        system = ActorSystem()
        actor = PingActor()
        ref = await system.spawn(actor)
        await system.send(ref, MessageEnvelope.make("ping"))
        assert actor.received == ["ping"]

    asyncio.run(run())
