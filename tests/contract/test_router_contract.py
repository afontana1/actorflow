import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.routing.broadcast import BroadcastRouter
from actorflow.routing.consistent_hash import ConsistentHashRouter
from actorflow.routing.content_based import ContentBasedRouter, RouteRule
from actorflow.runtime.system import ActorSystem


class Collector(BaseActor):
    def __init__(self) -> None:
        self.items: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)


def test_router_contracts_deliver_messages() -> None:
    async def run() -> None:
        system = ActorSystem()
        a = Collector()
        b = Collector()
        c = Collector()
        a_ref = await system.spawn(a)
        b_ref = await system.spawn(b)
        c_ref = await system.spawn(c)

        broadcast = BroadcastRouter(system.send, [a_ref, b_ref])
        await broadcast.route(MessageEnvelope.make("broadcast"))

        content = ContentBasedRouter(system.send, [RouteRule("only-c", lambda env: True, (c_ref,))])
        await content.route(MessageEnvelope.make("content"))

        hashed = ConsistentHashRouter(system.send, [a_ref, b_ref])
        await hashed.route(MessageEnvelope.make("hashed", headers={"routing_key": "same"}))

        assert a.items or b.items
        assert c.items == ["content"]

    asyncio.run(run())
