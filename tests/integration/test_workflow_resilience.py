import asyncio

import pytest

from actorflow.state.checkpoint import InMemoryCheckpointStore
from actorflow.workflow import OrchestratedWorkflowBuilder, RetryPolicy, StepExecutionError, StepTimeoutError
from actorflow.workflow.graph import GraphWorkflowBuilder
from actorflow.workflow.saga import SagaBuilder


def test_orchestrated_workflow_retries_and_checkpoints_steps() -> None:
    async def run() -> None:
        attempts = {"flaky": 0}
        store = InMemoryCheckpointStore()
        workflow = (
            OrchestratedWorkflowBuilder("checkout", checkpoint_store=store)
            .add_step("prepare", lambda state: {"prepared": True})
            .add_step(
                "flaky",
                lambda state: _flaky_step(attempts),
                retry_policy=RetryPolicy(max_retries=1),
            )
            .build()
        )

        result = await workflow.run({})
        latest = await store.latest("checkout")

        assert result.state["charged"] is True
        assert result.completed_steps == ["prepare", "flaky"]
        assert result.checkpoints_written == 2
        assert latest is not None
        assert latest.step_name == "flaky"
        assert latest.state["charged"] is True
        assert attempts["flaky"] == 2

    asyncio.run(run())


def _flaky_step(attempts: dict[str, int]) -> dict[str, bool]:
    attempts["flaky"] += 1
    if attempts["flaky"] == 1:
        raise RuntimeError("try again")
    return {"charged": True}


def test_orchestrated_workflow_timeout_raises_explicit_error() -> None:
    async def run() -> None:
        workflow = (
            OrchestratedWorkflowBuilder("timeouts")
            .add_step("slow", _slow_step, timeout_seconds=0.01)
            .build()
        )

        with pytest.raises(StepTimeoutError):
            await workflow.run({})

    asyncio.run(run())


async def _slow_step(state: dict[str, object]) -> dict[str, object]:
    await asyncio.sleep(0.05)
    return {"done": True}


def test_saga_checkpoints_completed_steps_before_failure() -> None:
    async def run() -> None:
        store = InMemoryCheckpointStore()
        events: list[str] = []
        workflow = (
            SagaBuilder("saga-payments", checkpoint_store=store)
            .add_step(
                "reserve",
                lambda state: events.append("reserve") or {"reserved": True},
                compensation=lambda state: events.append("undo_reserve"),
            )
            .add_step("charge", lambda state: (_ for _ in ()).throw(RuntimeError("boom")))
            .build()
        )

        with pytest.raises(StepExecutionError):
            await workflow.run({})

        history = await store.history("saga-payments")
        assert [item.step_name for item in history] == ["reserve"]
        assert events == ["reserve", "undo_reserve"]

    asyncio.run(run())


def test_graph_workflow_supports_retries_and_checkpoints() -> None:
    async def run() -> None:
        attempts = {"branch": 0}
        store = InMemoryCheckpointStore()
        workflow = (
            GraphWorkflowBuilder("graph-checkpoints", checkpoint_store=store)
            .add_step("start", lambda state: {"value": 2})
            .add_step("branch", lambda state: _graph_flaky(attempts), retry_policy=RetryPolicy(max_retries=1))
            .add_step("finish", lambda state: {"result": state["branch"] + 1})
            .add_edge("start", "branch")
            .add_edge("branch", "finish")
            .build()
        )

        result = await workflow.run({})
        history = await store.history("graph-checkpoints")

        assert result.state["result"] == 8
        assert result.checkpoints_written == 3
        assert [item.step_name for item in history] == ["start", "branch", "finish"]
        assert attempts["branch"] == 2

    asyncio.run(run())


def _graph_flaky(attempts: dict[str, int]) -> dict[str, int]:
    attempts["branch"] += 1
    if attempts["branch"] == 1:
        raise ValueError("retry branch")
    return {"branch": 7}
