import asyncio

from actorflow.runtime.system import ActorSystem
from actorflow.workflow.pipeline import PipelineBuilder


async def main() -> None:
    system = ActorSystem()
    workflow = (
        PipelineBuilder("numbers")
        .add_step("double", lambda value: value * 2)
        .add_step("increment", lambda value: value + 1)
        .build()
    )
    result = await workflow.run(system, 10)
    print(result)


if __name__ == "__main__":
    asyncio.run(main())
