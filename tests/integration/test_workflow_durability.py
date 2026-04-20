from __future__ import annotations

from actorflow.state.checkpoint import FileCheckpointStore
from actorflow.workflow.orchestrator import OrchestratedWorkflowBuilder


async def test_orchestrated_workflow_resumes_from_file_checkpoint(tmp_path):
    store = FileCheckpointStore(tmp_path / "checkpoints")
    seen_runs: list[str] = []

    def create(state):
        seen_runs.append("create")
        return {"created": True}

    def charge(state):
        seen_runs.append("charge")
        raise RuntimeError("boom")

    workflow = (
        OrchestratedWorkflowBuilder("payment-flow", checkpoint_store=store)
        .add_step("create", create)
        .add_step("charge", charge)
        .build()
    )

    try:
        await workflow.run()
    except RuntimeError:
        pass

    resumed = (
        OrchestratedWorkflowBuilder("payment-flow", checkpoint_store=FileCheckpointStore(tmp_path / "checkpoints"))
        .add_step("create", create)
        .add_step("charge", lambda state: {"charged": True})
        .build()
    )
    result = await resumed.run(resume=True)
    assert result.resumed_from_checkpoint is True
    assert result.completed_steps == ["create", "charge"]
    assert result.state["created"] is True
    assert result.state["charged"] is True
    assert seen_runs.count("create") == 1
