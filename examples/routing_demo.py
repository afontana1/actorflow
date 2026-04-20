import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.routing import BroadcastRouter, ConsistentHashRouter, ContentBasedRouter, DirectRouter, RouteRule, TopicPubSubRouter
from actorflow.runtime.system import ActorSystem


class Collector(BaseActor):
    def __init__(self, name: str) -> None:
        self.name = name
        self.items: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)


async def main() -> None:
    system = ActorSystem()
    a = Collector("a")
    b = Collector("b")
    c = Collector("c")
    a_ref = await system.spawn(a)
    b_ref = await system.spawn(b)
    c_ref = await system.spawn(c)

    await DirectRouter(system.send, a_ref).route(MessageEnvelope.make("direct"))

    pubsub = TopicPubSubRouter(system.send)
    pubsub.subscribe("events", a_ref)
    pubsub.subscribe("events", b_ref)
    await pubsub.route("events", MessageEnvelope.make("topic-event"))

    await BroadcastRouter(system.send, [a_ref, b_ref, c_ref]).route(MessageEnvelope.make("broadcast"))

    await ContentBasedRouter(
        system.send,
        [
            RouteRule("high-priority", lambda env: env.priority >= 10, (c_ref,)),
            RouteRule("default-a", lambda env: True, (a_ref,), stop_after_match=True),
        ],
    ).route(MessageEnvelope.make("decision", priority=10))

    hashed = ConsistentHashRouter(system.send, [a_ref, b_ref])
    await hashed.route(MessageEnvelope.make("partitioned", headers={"routing_key": "customer-42"}))

    print(a.name, a.items)
    print(b.name, b.items)
    print(c.name, c.items)
    await system.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
