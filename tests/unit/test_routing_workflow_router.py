import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.routing.workflow_router import WorkflowRoute, WorkflowRouter
from actorflow.runtime.system import ActorSystem


class Collector(BaseActor):
    def __init__(self) -> None:
        self.items: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)


def test_workflow_router_routes_conditionally_and_deduplicates_targets() -> None:
    async def run() -> None:
        system = ActorSystem()
        actor = Collector()
        other = Collector()
        actor_ref = await system.spawn(actor)
        other_ref = await system.spawn(other)

        router = WorkflowRouter(
            system.send,
            [
                WorkflowRoute("start", actor_ref, condition=lambda state: state.get("approved", False)),
                WorkflowRoute("start", actor_ref, condition=lambda state: True),
                WorkflowRoute("start", other_ref, condition=lambda state: True),
            ],
        )

        result = await router.route("start", {"approved": True}, MessageEnvelope.make("payload"))

        assert result.source == "start"
        assert result.delivered_to == (actor_ref, other_ref)
        assert actor.items == ["payload"]
        assert other.items == ["payload"]
        await system.shutdown()

    asyncio.run(run())
