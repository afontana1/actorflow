import asyncio

from actorflow.runtime.system import ActorSystem
from actorflow.state.checkpoint import InMemoryCheckpointStore
from actorflow.workflow.choreography import ChoreographyBuilder, ChoreographyOutcome
from actorflow.workflow.graph import GraphWorkflowBuilder
from actorflow.workflow.join import CountJoin
from actorflow.workflow.orchestrator import OrchestratedWorkflowBuilder
from actorflow.workflow.saga import SagaBuilder
from actorflow.workflow.step import StepExecutionError


def test_orchestrated_workflow_can_resume_from_checkpoint() -> None:
    async def run() -> None:
        store = InMemoryCheckpointStore()
        attempts = {"settle": 0}

        def settle(state):
            attempts["settle"] += 1
            if attempts["settle"] == 1:
                raise RuntimeError("boom")
            return {"settled": True}

        workflow = (
            OrchestratedWorkflowBuilder("resume-order", checkpoint_store=store)
            .add_step("reserve", lambda state: {"reserved": True})
            .add_step("settle", settle)
            .build()
        )

        try:
            await workflow.run()
        except StepExecutionError:
            pass
        else:
            raise AssertionError("expected StepExecutionError")

        resumed = await workflow.run(resume=True)
        assert resumed.resumed_from_checkpoint is True
        assert resumed.state == {"reserved": True, "settled": True}
        assert resumed.completed_steps == ["reserve", "settle"]

    asyncio.run(run())


def test_saga_workflow_can_resume_remaining_steps() -> None:
    async def run() -> None:
        store = InMemoryCheckpointStore()
        attempts = {"bill": 0}

        def bill(state):
            attempts["bill"] += 1
            if attempts["bill"] == 1:
                raise RuntimeError("bill failed")
            return {"billed": True}

        workflow = (
            SagaBuilder("saga-resume", checkpoint_store=store)
            .add_step("reserve", lambda state: {"reserved": True}, compensation=lambda state: state.update({"reserved": False}))
            .add_step("bill", bill, compensation=lambda state: state.update({"billed": False}))
            .build()
        )

        try:
            await workflow.run()
        except StepExecutionError:
            pass
        else:
            raise AssertionError("expected StepExecutionError")

        resumed = await workflow.run(resume=True)
        assert resumed.resumed_from_checkpoint is True
        assert resumed.state["reserved"] is True
        assert resumed.state["billed"] is True

    asyncio.run(run())


def test_graph_workflow_supports_branching_fanout_and_count_join() -> None:
    async def run() -> None:
        workflow = (
            GraphWorkflowBuilder("graph")
            .add_step("start", lambda state: {"flag": True, "seed": 2})
            .add_step("branch_yes", lambda state: {"path": "yes"})
            .add_step("branch_no", lambda state: {"path": "no"})
            .add_step("fan_a", lambda state: {"a": state["seed"] + 1})
            .add_step("fan_b", lambda state: {"b": state["seed"] + 2})
            .add_step("join", lambda state: {"joined": state.get("a", 0) + state.get("b", 0)}, join_policy=CountJoin(2))
            .add_branch("start", "branch_yes", "branch_no", predicate=lambda state: bool(state["flag"]))
            .add_fan_out("branch_yes", ["fan_a", "fan_b"])
            .add_edge("fan_a", "join")
            .add_edge("fan_b", "join")
            .build()
        )

        result = await workflow.run()

        assert result.state["path"] == "yes"
        assert result.state["joined"] == 7
        assert "branch_no" not in result.completed_steps

    asyncio.run(run())


def test_choreography_workflow_completes_via_publications() -> None:
    async def run() -> None:
        system = ActorSystem()
        workflow = (
            ChoreographyBuilder("choreo")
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

        result = await workflow.run(system, initial_topic="orders.created", payload={"id": "o-1"})

        assert result.state["validated"] is True
        assert result.state["completed"] is True
        assert result.completed_steps == ["validate", "complete"]
        await system.shutdown()

    asyncio.run(run())
