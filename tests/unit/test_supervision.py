import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem
from actorflow.supervision.backoff import ExponentialBackoff
from actorflow.supervision.strategy import OneForOneSupervisorStrategy


class FailingActor(BaseActor):
    async def on_receive(self, ctx, msg):
        raise RuntimeError("boom")


class FlakyActor(BaseActor):
    def __init__(self) -> None:
        self.seen: list[str] = []

    async def on_receive(self, ctx, msg):
        self.seen.append(msg.message_type)
        if msg.message_type == "fail":
            raise RuntimeError("boom")


def test_supervisor_can_stop_failing_actor() -> None:
    async def run() -> None:
        system = ActorSystem(supervisor=OneForOneSupervisorStrategy(default="stop"))
        ref = await system.spawn(FailingActor(), name="bad")
        await system.send(ref, MessageEnvelope.make("x"))
        assert not system._registry.contains(ref)
        assert system.dead_letters.size() == 1

    asyncio.run(run())


def test_supervisor_can_restart_actor_with_factory() -> None:
    async def run() -> None:
        system = ActorSystem(
            supervisor=OneForOneSupervisorStrategy(
                default="restart",
                max_restarts=1,
                backoff=ExponentialBackoff(min_seconds=0.0),
            )
        )
        ref = await system.spawn(FlakyActor(), name="flaky", actor_factory=FlakyActor)
        await system.send(ref, MessageEnvelope.make("fail", message_type="fail"))
        cell = system._registry.get(ref)
        assert cell.restart_count == 1
        assert isinstance(cell.actor, FlakyActor)
        assert cell.actor.seen == []
        await system.send(ref, MessageEnvelope.make("ok", message_type="ok"))
        assert cell.actor.seen == ["ok"]

    asyncio.run(run())
