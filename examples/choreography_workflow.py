import asyncio

from actorflow.runtime.system import ActorSystem
from actorflow.workflow import ChoreographyBuilder, ChoreographyOutcome


async def main() -> None:
    system = ActorSystem()
    workflow = (
        ChoreographyBuilder("order-choreo")
        .add_step(
            "validate",
            "orders.created",
            lambda payload, state: ChoreographyOutcome(
                state_update={"order_id": payload["id"], "validated": True},
                publications=(("orders.validated", {"id": payload["id"]}),),
            ),
        )
        .add_step(
            "complete",
            "orders.validated",
            lambda payload, state: ChoreographyOutcome(
                state_update={"completed": payload["id"] == state["order_id"]},
                is_terminal=True,
            ),
        )
        .build()
    )

    result = await workflow.run(system, initial_topic="orders.created", payload={"id": "order-1"})
    print(result)
    await system.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
