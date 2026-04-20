from __future__ import annotations

import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem


class ReminderActor(BaseActor):
    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        if msg.message_type == "start":
            print("arming reminder")
            await ctx.schedule_timeout(0.1, message_type="reminder", payload="time is up")
            return
        print(f"received: {msg.message_type} -> {msg.payload}")


async def main() -> None:
    system = ActorSystem()
    ref = await system.spawn(ReminderActor(), name="reminder")
    await system.send(ref, MessageEnvelope.make("boot", message_type="start"))
    await asyncio.sleep(0.2)
    await system.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
