import asyncio

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.runtime.system import ActorSystem
from actorflow.workflow.pipeline import PipelineBuilder


class Collector(BaseActor):
    def __init__(self) -> None:
        self.items: list[object] = []

    async def on_receive(self, ctx, msg: MessageEnvelope[object]) -> None:
        self.items.append(msg.payload)


def test_pubsub_and_pipeline_can_coexist() -> None:
    async def run() -> None:
        system = ActorSystem()
        collector = Collector()
        ref = await system.spawn(collector, name="collector")
        await system.subscribe("numbers.done", ref)

        workflow = (
            PipelineBuilder("numbers")
            .add_step("double", lambda value: value * 2)
            .add_step("publish", lambda value: value)
            .build()
        )
        result = await workflow.run(system, 4)
        await system.publish("numbers.done", MessageEnvelope.make(result.output_value))
        assert collector.items == [8]

    asyncio.run(run())
