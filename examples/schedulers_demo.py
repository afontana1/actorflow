from __future__ import annotations

import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.scheduler import PriorityScheduler
from actorflow.runtime.system import ActorSystem


class Printer(BaseActor):
    def __init__(self, label: str) -> None:
        self.label = label

    async def on_receive(self, ctx, msg: MessageEnvelope[str]) -> None:
        print(f"{self.label} received {msg.payload!r} priority={msg.priority}")


async def main() -> None:
    system = ActorSystem(scheduler=PriorityScheduler(), max_messages_per_run=2)
    low = await system.spawn(Printer("low"), name="low")
    high = await system.spawn(Printer("high"), name="high")

    await asyncio.gather(
        system.send(low, MessageEnvelope.make("background", priority=1)),
        system.send(high, MessageEnvelope.make("urgent", priority=10)),
    )
    await system.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
