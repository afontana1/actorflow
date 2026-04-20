import asyncio

from actorflow.state.fsm import FiniteStateMachine, Transition


def test_fsm_transitions() -> None:
    async def run() -> None:
        fsm = FiniteStateMachine("idle")
        fsm.add_transition("idle", "start", Transition(target="running"))
        state = await fsm.apply("start")
        assert state == "running"
        assert fsm.state == "running"

    asyncio.run(run())
