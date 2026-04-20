import asyncio

from actorflow.workflow import GraphWorkflowBuilder


async def main() -> None:
    workflow = (
        GraphWorkflowBuilder("graph-demo")
        .add_step("start", lambda state: {"value": 10})
        .add_step("left", lambda state: {"left": state["value"] + 1})
        .add_step("right", lambda state: {"right": state["value"] + 2})
        .add_step("join", lambda state: {"total": state["left"] + state["right"]})
        .add_edge("start", "left")
        .add_edge("start", "right")
        .add_edge("left", "join")
        .add_edge("right", "join")
        .build()
    )

    result = await workflow.run({})
    print(result)


if __name__ == "__main__":
    asyncio.run(main())
