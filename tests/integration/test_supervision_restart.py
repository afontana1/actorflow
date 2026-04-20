import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem
from actorflow.supervision.strategy import OneForOneSupervisorStrategy


class ChildActor(BaseActor):
    async def on_receive(self, ctx, msg):
        raise RuntimeError("child boom")


class ParentActor(BaseActor):
    def __init__(self) -> None:
        self.started = 0
        self.stopped = 0

    async def on_start(self, ctx):
        self.started += 1

    async def on_stop(self, ctx):
        self.stopped += 1

    async def on_receive(self, ctx, msg):
        return None


class CountingActor(BaseActor):
    def __init__(self) -> None:
        self.events: list[str] = []

    async def on_start(self, ctx):
        self.events.append("start")

    async def on_stop(self, ctx):
        self.events.append("stop")

    async def on_receive(self, ctx, msg):
        self.events.append(msg.message_type)
        if msg.message_type == "boom":
            raise RuntimeError("boom")


def test_restart_recreates_actor_and_keeps_system_alive() -> None:
    async def run() -> None:
        system = ActorSystem(supervisor=OneForOneSupervisorStrategy(default="restart", max_restarts=2))
        ref = await system.spawn(CountingActor(), name="counter", actor_factory=CountingActor)
        await system.send(ref, MessageEnvelope.make("boom", message_type="boom"))
        cell = system._registry.get(ref)
        assert cell.restart_count == 1
        assert cell.actor.events == ["start"]
        await system.send(ref, MessageEnvelope.make("ok", message_type="ok"))
        assert cell.actor.events == ["start", "ok"]

    asyncio.run(run())


def test_escalation_uses_parent_from_supervision_tree() -> None:
    async def run() -> None:
        system = ActorSystem(supervisor=OneForOneSupervisorStrategy(default="escalate"))
        parent_ref = await system.spawn(ParentActor(), name="parent", actor_factory=ParentActor)
        child_ref = await system.spawn(ChildActor(), name="child", parent=parent_ref)
        await system.send(child_ref, MessageEnvelope.make("boom", message_type="boom"))
        assert not system._registry.contains(child_ref)
        assert system._registry.contains(parent_ref)
        assert system.dead_letters.size() == 1
        assert system.supervision_tree.parent_of(child_ref) is None

    asyncio.run(run())
