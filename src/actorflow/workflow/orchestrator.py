from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, Sequence

from actorflow.state.checkpoint import CheckpointStore, WorkflowCheckpoint
from actorflow.workflow.step import OrchestratedStep, RetryPolicy, execute_step_handler, maybe_await


@dataclass(slots=True)
class WorkflowExecutionResult:
    workflow_name: str
    state: dict[str, Any]
    completed_steps: list[str] = field(default_factory=list)
    checkpoints_written: int = 0
    resumed_from_checkpoint: bool = False


class OrchestratedWorkflow:
    def __init__(self, name: str, steps: Sequence[OrchestratedStep], *, checkpoint_store: CheckpointStore | None = None) -> None:
        if not steps:
            raise ValueError("orchestrated workflow requires at least one step")
        step_names = [step.name for step in steps]
        if len(step_names) != len(set(step_names)):
            raise ValueError("orchestrated workflow step names must be unique")
        self.name = name
        self.steps = tuple(steps)
        self._checkpoint_store = checkpoint_store

    async def run(self, initial_state: dict[str, Any] | None = None, *, resume: bool = False) -> WorkflowExecutionResult:
        state = dict(initial_state or {})
        completed: list[OrchestratedStep] = []
        checkpoints_written = 0
        resumed_from_checkpoint = False
        if resume:
            if self._checkpoint_store is None:
                raise ValueError("resume requires a checkpoint_store")
            checkpoint = await self._checkpoint_store.latest(self.name)
            if checkpoint is not None:
                state = dict(checkpoint.state)
                completed_names = set(checkpoint.completed_steps)
                completed = [step for step in self.steps if step.name in completed_names]
                resumed_from_checkpoint = True
        remaining_steps = [step for step in self.steps if step.name not in {s.name for s in completed}]
        try:
            for step in remaining_steps:
                delta = await execute_step_handler(
                    step.name,
                    step.handler,
                    state,
                    retry_policy=step.retry_policy,
                    timeout_seconds=step.timeout_seconds,
                )
                if delta:
                    state.update(delta)
                completed.append(step)
                if self._checkpoint_store is not None:
                    await self._checkpoint_store.save(
                        WorkflowCheckpoint(
                            workflow_name=self.name,
                            step_name=step.name,
                            state=dict(state),
                            completed_steps=tuple(s.name for s in completed),
                        )
                    )
                    checkpoints_written += 1
        except Exception:
            for step in reversed(completed):
                if step.compensation is not None:
                    await maybe_await(step.compensation(state))
            raise
        return WorkflowExecutionResult(
            workflow_name=self.name,
            state=state,
            completed_steps=[step.name for step in completed],
            checkpoints_written=checkpoints_written,
            resumed_from_checkpoint=resumed_from_checkpoint,
        )

    def run_sync(self, initial_state: dict[str, Any] | None = None, *, resume: bool = False) -> WorkflowExecutionResult:
        return asyncio.run(self.run(initial_state=initial_state, resume=resume))


class OrchestratedWorkflowBuilder:
    def __init__(self, name: str, *, checkpoint_store: CheckpointStore | None = None) -> None:
        self._name = name
        self._steps: list[OrchestratedStep] = []
        self._checkpoint_store = checkpoint_store

    def add_step(self, name: str, handler, *, compensation=None, metadata=None, retry_policy: RetryPolicy | None = None, timeout_seconds: float | None = None) -> "OrchestratedWorkflowBuilder":
        self._steps.append(
            OrchestratedStep(
                name=name,
                handler=handler,
                compensation=compensation,
                metadata=metadata or {},
                retry_policy=retry_policy or RetryPolicy(),
                timeout_seconds=timeout_seconds,
            )
        )
        return self

    def build(self) -> OrchestratedWorkflow:
        return OrchestratedWorkflow(name=self._name, steps=tuple(self._steps), checkpoint_store=self._checkpoint_store)
