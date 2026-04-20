import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.routing.broadcast import BroadcastRouter
from actorflow.routing.consistent_hash import ConsistentHashRouter
from actorflow.routing.content_based import ContentBasedRouter, RouteRule
from actorflow.runtime.system import ActorSystem


class Collector(BaseActor):
    def __init__(self, name: str) -> None:
        self.name = name
        self.items: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)


def test_broadcast_router_delivers_to_all_targets() -> None:
    async def run() -> None:
        system = ActorSystem()
        left = Collector("left")
        right = Collector("right")
        left_ref = await system.spawn(left)
        right_ref = await system.spawn(right)
        router = BroadcastRouter(system.send, [left_ref, right_ref])

        result = await router.route(MessageEnvelope.make("event", message_type="broadcast"))

        assert len(result.delivered_to) == 2
        assert left.items == ["event"]
        assert right.items == ["event"]

    asyncio.run(run())


def test_content_based_router_matches_rules_and_default() -> None:
    async def run() -> None:
        system = ActorSystem()
        high = Collector("high")
        normal = Collector("normal")
        fallback = Collector("fallback")
        high_ref = await system.spawn(high)
        normal_ref = await system.spawn(normal)
        fallback_ref = await system.spawn(fallback)
        router = ContentBasedRouter(
            system.send,
            rules=[
                RouteRule("priority", lambda env: env.priority >= 10, (high_ref,)),
                RouteRule("value", lambda env: env.payload == "go", (normal_ref,)),
            ],
            default_targets=[fallback_ref],
        )

        result_high = await router.route(MessageEnvelope.make("ignored", priority=10))
        result_default = await router.route(MessageEnvelope.make("other", priority=1))

        assert result_high.matched_rules == ("priority",)
        assert high.items == ["ignored"]
        assert fallback.items == ["other"]
        assert result_default.delivered_to == (fallback_ref,)

    asyncio.run(run())


def test_consistent_hash_router_resolves_same_key_to_same_target() -> None:
    async def run() -> None:
        system = ActorSystem()
        first = Collector("first")
        second = Collector("second")
        first_ref = await system.spawn(first)
        second_ref = await system.spawn(second)
        router = ConsistentHashRouter(system.send, [first_ref, second_ref])

        a = router.resolve(MessageEnvelope.make({"x": 1}, headers={"routing_key": "customer-1"}))
        b = router.resolve(MessageEnvelope.make({"x": 2}, headers={"routing_key": "customer-1"}))

        assert a.target == b.target
        await router.route(MessageEnvelope.make("payload", headers={"routing_key": "customer-1"}))
        assert (first.items == ["payload"]) != (second.items == ["payload"])

    asyncio.run(run())
