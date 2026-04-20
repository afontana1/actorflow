import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem


class PrinterActor(BaseActor):
    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        print(f"received from={msg.sender} payload={msg.payload}")


async def main() -> None:
    system = ActorSystem()
    actor = await system.spawn(PrinterActor(), name="printer")
    await system.send(actor, MessageEnvelope.make("hello"))
    await asyncio.sleep(0)


if __name__ == "__main__":
    asyncio.run(main())
