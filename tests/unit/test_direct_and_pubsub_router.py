import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.routing.direct import DirectRouter
from actorflow.routing.pubsub import TopicPubSubRouter
from actorflow.runtime.system import ActorSystem


class Collector(BaseActor):
    def __init__(self) -> None:
        self.items: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)


def test_direct_router_delivers_to_single_target() -> None:
    async def run() -> None:
        system = ActorSystem()
        collector = Collector()
        ref = await system.spawn(collector)
        router = DirectRouter(system.send, ref)

        result = await router.route(MessageEnvelope.make("hello"))

        assert result.target == ref
        assert collector.items == ["hello"]
        await system.shutdown()

    asyncio.run(run())


def test_topic_pubsub_router_tracks_subscriptions() -> None:
    async def run() -> None:
        system = ActorSystem()
        left = Collector()
        right = Collector()
        left_ref = await system.spawn(left)
        right_ref = await system.spawn(right)
        router = TopicPubSubRouter(system.send)
        router.subscribe("orders", left_ref)
        router.subscribe("orders", right_ref)

        result = await router.route("orders", MessageEnvelope.make("created"), exclude=[right_ref])

        assert result.topic == "orders"
        assert result.delivered_to == (left_ref,)
        assert left.items == ["created"]
        assert right.items == []
        await system.shutdown()

    asyncio.run(run())
