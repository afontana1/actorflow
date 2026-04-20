import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.mailbox.bounded import BoundedMailbox
from actorflow.mailbox.priority import PriorityMailbox
from actorflow.runtime.system import ActorSystem


class PrintActor(BaseActor):
    async def on_receive(self, ctx, msg: MessageEnvelope[str]) -> None:
        print(f"{ctx.actor_id} received {msg.payload!r} priority={msg.priority}")


async def main() -> None:
    system = ActorSystem()

    priority_ref = await system.spawn(PrintActor(), name="priority-worker", mailbox_factory=PriorityMailbox)
    bounded_ref = await system.spawn(
        PrintActor(),
        name="bounded-worker",
        mailbox=BoundedMailbox(maxsize=2, overflow_policy="drop_oldest"),
    )

    await system.send(priority_ref, MessageEnvelope.make("low", message_type="work", priority=1))
    await system.send(priority_ref, MessageEnvelope.make("urgent", message_type="work", priority=10))
    await system.send(priority_ref, MessageEnvelope.make("medium", message_type="work", priority=5))

    await system.send(bounded_ref, MessageEnvelope.make("one", message_type="work"))
    await system.send(bounded_ref, MessageEnvelope.make("two", message_type="work"))
    await system.send(bounded_ref, MessageEnvelope.make("three", message_type="work"))

    await asyncio.sleep(0.05)
    await system.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
