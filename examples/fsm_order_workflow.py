import asyncio

from actorflow.state.fsm import FiniteStateMachine, Transition
from actorflow.workflow.orchestrator import OrchestratedWorkflowBuilder


async def main() -> None:
    fsm = FiniteStateMachine("created")
    fsm.add_transition("created", "pay", Transition(target="paid"))
    fsm.add_transition("paid", "ship", Transition(target="shipped"))

    async def pay(state):
        await fsm.apply("pay")
        return {"status": fsm.state}

    async def ship(state):
        await fsm.apply("ship")
        return {"status": fsm.state}

    workflow = (
        OrchestratedWorkflowBuilder("order")
        .add_step("pay", pay)
        .add_step("ship", ship)
        .build()
    )

    result = await workflow.run({"order_id": "o-1", "status": "created"})
    print(result)


if __name__ == "__main__":
    asyncio.run(main())
