import asyncio

from actorflow.runtime.system import ActorSystem
from actorflow.workflow.pipeline import PipelineBuilder


def test_pipeline_workflow_transforms_value_in_order() -> None:
    async def run() -> None:
        system = ActorSystem()
        workflow = (
            PipelineBuilder("numbers")
            .add_step("double", lambda value: value * 2)
            .add_step("increment", lambda value: value + 1)
            .build()
        )

        result = await workflow.run(system, 3)
        assert result.input_value == 3
        assert result.output_value == 7
        assert result.steps == ("double", "increment")

    asyncio.run(run())
