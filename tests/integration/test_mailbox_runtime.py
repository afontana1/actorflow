from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.mailbox.bounded import BoundedMailbox
from actorflow.mailbox.priority import PriorityMailbox
from actorflow.runtime.system import ActorSystem


class RecordingActor(BaseActor):
    def __init__(self, seen: list[str]) -> None:
        self.seen = seen

    async def on_receive(self, ctx, msg: MessageEnvelope[str]) -> None:
        self.seen.append(msg.payload)


async def test_priority_mailbox_affects_runtime_delivery_order() -> None:
    system = ActorSystem()
    seen: list[str] = []
    ref = await system.spawn(RecordingActor(seen), mailbox_factory=PriorityMailbox)

    await system.send(ref, MessageEnvelope.make("low", message_type="value", priority=1))
    await system.send(ref, MessageEnvelope.make("high", message_type="value", priority=10))
    await system.send(ref, MessageEnvelope.make("mid", message_type="value", priority=5))

    assert seen == ["low", "high", "mid"]


async def test_bounded_mailbox_overflow_goes_to_dead_letters() -> None:
    system = ActorSystem()
    seen: list[str] = []
    ref = await system.spawn(RecordingActor(seen), mailbox=BoundedMailbox(maxsize=1, overflow_policy="reject"))

    first = MessageEnvelope.make("one", message_type="value")
    second = MessageEnvelope.make("two", message_type="value")

    cell = system._registry.get(ref)
    cell.mailbox.push(first)
    await system.send(ref, second)

    dead_letters = system.dead_letters.items()
    assert len(dead_letters) == 1
    assert dead_letters[0].envelope.message_id == second.message_id
    assert dead_letters[0].reason == "mailbox-full"
