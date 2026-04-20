import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.scheduler import PriorityScheduler
from actorflow.runtime.system import ActorSystem


class Collector(BaseActor):
    def __init__(self, name: str, sink: list[str]) -> None:
        self._name = name
        self._sink = sink

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self._sink.append(f"{self._name}:{msg.payload}")


class BatchCollector(BaseActor):
    def __init__(self) -> None:
        self.items: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)


def test_priority_scheduler_prefers_actor_with_higher_priority_message() -> None:
    async def run() -> None:
        observed: list[str] = []
        system = ActorSystem(scheduler=PriorityScheduler(), auto_drain=False)
        low = await system.spawn(Collector("low", observed), name="low")
        high = await system.spawn(Collector("high", observed), name="high")

        send_low = asyncio.create_task(system.send(low, MessageEnvelope.make("first", priority=1)))
        send_high = asyncio.create_task(system.send(high, MessageEnvelope.make("second", priority=10)))
        await asyncio.gather(send_low, send_high)
        await system.drain()

        assert observed[0] == "high:second"
        assert observed[1] == "low:first"

    asyncio.run(run())


def test_batching_dispatcher_processes_multiple_messages_in_one_run() -> None:
    async def run() -> None:
        actor = BatchCollector()
        system = ActorSystem(max_messages_per_run=3)
        ref = await system.spawn(actor, name="batch")

        await asyncio.gather(
            system.send(ref, MessageEnvelope.make(1)),
            system.send(ref, MessageEnvelope.make(2)),
            system.send(ref, MessageEnvelope.make(3)),
        )

        assert actor.items == [1, 2, 3]

    asyncio.run(run())
