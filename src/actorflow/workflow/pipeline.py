from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Iterable, Sequence

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.runtime.system import ActorSystem
from actorflow.workflow.step import PipelineStep, maybe_await


@dataclass(frozen=True, slots=True)
class PipelineRunResult:
    input_value: Any
    output_value: Any
    steps: tuple[str, ...]


class _PipelineStageActor(BaseActor):
    def __init__(self, *, step: PipelineStep, next_ref: ActorRef) -> None:
        self._step = step
        self._next_ref = next_ref

    async def on_receive(self, ctx, msg: MessageEnvelope[Any]) -> None:
        value = await maybe_await(self._step.handler(msg.payload))
        await ctx.send(
            self._next_ref,
            MessageEnvelope.make(
                value,
                message_type=msg.message_type,
                correlation_id=msg.correlation_id,
                causation_id=msg.message_id,
                headers={**dict(msg.headers), "step": self._step.name},
            ),
        )


class _PipelineTerminalActor(BaseActor):
    def __init__(self, future: asyncio.Future[Any]) -> None:
        self._future = future

    async def on_receive(self, ctx, msg: MessageEnvelope[Any]) -> None:
        if not self._future.done():
            self._future.set_result(msg.payload)


class PipelineWorkflow:
    def __init__(self, name: str, steps: Sequence[PipelineStep]) -> None:
        if not steps:
            raise ValueError("pipeline requires at least one step")
        self.name = name
        self.steps = tuple(steps)

    async def deploy(self, system: ActorSystem, sink: ActorRef) -> ActorRef:
        next_ref: ActorRef = sink
        for step in reversed(self.steps):
            next_ref = await system.spawn(
                _PipelineStageActor(step=step, next_ref=next_ref),
                name=f"{self.name}.{step.name}",
            )
        return next_ref

    async def run(self, system: ActorSystem, value: Any, *, timeout: float = 5.0) -> PipelineRunResult:
        future: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        sink = await system.spawn(_PipelineTerminalActor(future), name=f"{self.name}.result")
        entry = await self.deploy(system, sink)
        await system.send(entry, MessageEnvelope.make(value, correlation_id=self.name))
        output = await asyncio.wait_for(future, timeout=timeout)
        return PipelineRunResult(input_value=value, output_value=output, steps=tuple(step.name for step in self.steps))


class PipelineBuilder:
    def __init__(self, name: str) -> None:
        self._name = name
        self._steps: list[PipelineStep] = []

    def add_step(self, name: str, handler) -> "PipelineBuilder":
        self._steps.append(PipelineStep(name=name, handler=handler))
        return self

    def extend(self, steps: Iterable[PipelineStep]) -> "PipelineBuilder":
        self._steps.extend(steps)
        return self

    def build(self) -> PipelineWorkflow:
        return PipelineWorkflow(name=self._name, steps=tuple(self._steps))
