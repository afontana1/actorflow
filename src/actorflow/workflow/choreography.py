from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Sequence

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.runtime.system import ActorSystem
from actorflow.state.checkpoint import CheckpointStore, WorkflowCheckpoint
from actorflow.workflow.step import maybe_await


@dataclass(frozen=True, slots=True)
class ChoreographyOutcome:
    state_update: Mapping[str, Any] = field(default_factory=dict)
    publications: tuple[tuple[str, Any], ...] = field(default_factory=tuple)
    is_terminal: bool = False


@dataclass(frozen=True, slots=True)
class ChoreographyStep:
    name: str
    subscribe_topic: str
    handler: Any
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class ChoreographyResult:
    workflow_name: str
    state: dict[str, Any]
    completed_steps: list[str]
    checkpoints_written: int = 0


class _ChoreographyActor(BaseActor):
    def __init__(
        self,
        *,
        step: ChoreographyStep,
        state: dict[str, Any],
        completed_steps: list[str],
        completion_future: asyncio.Future[ChoreographyResult],
        workflow_name: str,
        checkpoint_store: CheckpointStore | None = None,
    ) -> None:
        self._step = step
        self._state = state
        self._completed_steps = completed_steps
        self._completion_future = completion_future
        self._workflow_name = workflow_name
        self._checkpoint_store = checkpoint_store
        self._checkpoints_written = 0

    async def on_receive(self, ctx, msg: MessageEnvelope[Any]) -> None:
        outcome = await maybe_await(self._step.handler(msg.payload, self._state))
        if outcome is None:
            outcome = ChoreographyOutcome()
        if not isinstance(outcome, ChoreographyOutcome):
            raise TypeError("choreography step handlers must return ChoreographyOutcome or None")
        if outcome.state_update:
            self._state.update(dict(outcome.state_update))
        self._completed_steps.append(self._step.name)
        if self._checkpoint_store is not None:
            await self._checkpoint_store.save(
                WorkflowCheckpoint(
                    workflow_name=self._workflow_name,
                    step_name=self._step.name,
                    state=dict(self._state),
                    completed_steps=tuple(self._completed_steps),
                )
            )
            self._checkpoints_written += 1
        for topic, payload in outcome.publications:
            await ctx.publish(topic, MessageEnvelope.make(payload, correlation_id=msg.correlation_id, causation_id=msg.message_id))
        if outcome.is_terminal and not self._completion_future.done():
            self._completion_future.set_result(
                ChoreographyResult(
                    workflow_name=self._workflow_name,
                    state=dict(self._state),
                    completed_steps=list(self._completed_steps),
                    checkpoints_written=self._checkpoints_written,
                )
            )


class ChoreographyWorkflow:
    def __init__(self, name: str, steps: Sequence[ChoreographyStep], *, checkpoint_store: CheckpointStore | None = None) -> None:
        if not steps:
            raise ValueError("choreography requires at least one step")
        self.name = name
        self.steps = tuple(steps)
        self._checkpoint_store = checkpoint_store

    async def deploy(self, system: ActorSystem, *, state: dict[str, Any], completed_steps: list[str], completion_future: asyncio.Future[ChoreographyResult]) -> tuple[ActorRef, ...]:
        refs: list[ActorRef] = []
        for step in self.steps:
            ref = await system.spawn(
                _ChoreographyActor(
                    step=step,
                    state=state,
                    completed_steps=completed_steps,
                    completion_future=completion_future,
                    workflow_name=self.name,
                    checkpoint_store=self._checkpoint_store,
                ),
                name=f"{self.name}.{step.name}",
            )
            await system.subscribe(step.subscribe_topic, ref)
            refs.append(ref)
        return tuple(refs)

    async def run(
        self,
        system: ActorSystem,
        *,
        initial_topic: str,
        payload: Any,
        initial_state: dict[str, Any] | None = None,
        timeout: float = 5.0,
    ) -> ChoreographyResult:
        state = dict(initial_state or {})
        completed_steps: list[str] = []
        future: asyncio.Future[ChoreographyResult] = asyncio.get_running_loop().create_future()
        refs = await self.deploy(system, state=state, completed_steps=completed_steps, completion_future=future)
        try:
            await system.publish(initial_topic, MessageEnvelope.make(payload, correlation_id=self.name))
            return await asyncio.wait_for(future, timeout=timeout)
        finally:
            for ref in refs:
                await system.stop(ref)


class ChoreographyBuilder:
    def __init__(self, name: str, *, checkpoint_store: CheckpointStore | None = None) -> None:
        self._name = name
        self._steps: list[ChoreographyStep] = []
        self._checkpoint_store = checkpoint_store

    def add_step(self, name: str, subscribe_topic: str, handler, *, metadata: Mapping[str, Any] | None = None) -> "ChoreographyBuilder":
        self._steps.append(ChoreographyStep(name=name, subscribe_topic=subscribe_topic, handler=handler, metadata=metadata or {}))
        return self

    def extend(self, steps: Iterable[ChoreographyStep]) -> "ChoreographyBuilder":
        self._steps.extend(steps)
        return self

    def build(self) -> ChoreographyWorkflow:
        return ChoreographyWorkflow(self._name, self._steps, checkpoint_store=self._checkpoint_store)
