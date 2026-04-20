import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem


class DelayedCollector(BaseActor):
    def __init__(self) -> None:
        self.items: list[object] = []
        self.timeout_event = asyncio.Event()

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)
        if msg.message_type == "arm-timeout":
            await ctx.schedule_timeout(0.01, message_type="timeout", payload="expired")
        if msg.message_type == "timeout":
            self.timeout_event.set()


def test_send_after_delivers_message_later() -> None:
    async def run() -> None:
        system = ActorSystem()
        actor = DelayedCollector()
        ref = await system.spawn(actor, name="delayed")

        await system.send_after(0.01, ref, MessageEnvelope.make("later", message_type="delayed"))
        assert actor.items == []

        await asyncio.sleep(0.03)
        assert actor.items == ["later"]
        assert system.timer_scheduler.pending_count() == 0
        await system.shutdown()

    asyncio.run(run())


def test_actor_context_can_schedule_timeout_to_self() -> None:
    async def run() -> None:
        system = ActorSystem()
        actor = DelayedCollector()
        ref = await system.spawn(actor, name="timeout-actor")

        await system.send(ref, MessageEnvelope.make("arm", message_type="arm-timeout"))
        await asyncio.wait_for(actor.timeout_event.wait(), timeout=0.2)

        assert actor.items == ["arm", "expired"]
        await system.shutdown()

    asyncio.run(run())
