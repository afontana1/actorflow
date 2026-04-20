from __future__ import annotations

import asyncio
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Mapping, Sequence

from actorflow.state.checkpoint import CheckpointStore, WorkflowCheckpoint
from actorflow.workflow.join import AllOfJoin, JoinPolicy
from actorflow.workflow.step import RetryPolicy, WorkflowHandler, execute_step_handler

StatePredicate = Callable[[dict[str, Any]], bool]


@dataclass(frozen=True, slots=True)
class GraphStep:
    name: str
    handler: WorkflowHandler
    metadata: Mapping[str, Any] = field(default_factory=dict)
    join_policy: JoinPolicy = field(default_factory=AllOfJoin)
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)
    timeout_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class GraphEdge:
    source: str
    target: str
    condition: StatePredicate | None = None


@dataclass(slots=True)
class GraphWorkflowResult:
    workflow_name: str
    state: dict[str, Any]
    completed_steps: list[str]
    checkpoints_written: int = 0
    resumed_from_checkpoint: bool = False


class GraphWorkflow:
    def __init__(self, name: str, steps: Sequence[GraphStep], edges: Sequence[GraphEdge], *, checkpoint_store: CheckpointStore | None = None, parallel_execution: bool = False, max_concurrency: int | None = None) -> None:
        if not steps:
            raise ValueError("graph workflow requires at least one step")
        self.name = name
        self.steps = tuple(steps)
        self.edges = tuple(edges)
        self._checkpoint_store = checkpoint_store
        self._parallel_execution = parallel_execution
        self._max_concurrency = max_concurrency or max(1, len(steps))
        self._step_by_name = {step.name: step for step in steps}
        if len(self._step_by_name) != len(self.steps):
            raise ValueError("graph workflow step names must be unique")
        for edge in edges:
            if edge.source not in self._step_by_name or edge.target not in self._step_by_name:
                raise ValueError("graph workflow edges must reference known steps")
        self._incoming: dict[str, set[str]] = defaultdict(set)
        self._outgoing: dict[str, list[GraphEdge]] = defaultdict(list)
        for edge in self.edges:
            self._incoming[edge.target].add(edge.source)
            self._outgoing[edge.source].append(edge)

    async def run(self, initial_state: dict[str, Any] | None = None, *, resume: bool = False) -> GraphWorkflowResult:
        state = dict(initial_state or {})
        completed_steps: list[str] = []
        checkpoints_written = 0
        resumed_from_checkpoint = False
        if resume:
            if self._checkpoint_store is None:
                raise ValueError("resume requires a checkpoint_store")
            checkpoint = await self._checkpoint_store.latest(self.name)
            if checkpoint is not None:
                state = dict(checkpoint.state)
                completed_steps = list(checkpoint.completed_steps)
                resumed_from_checkpoint = True
        executed: set[str] = set(completed_steps)
        satisfied_predecessors: dict[str, set[str]] = defaultdict(set)
        for step_name in executed:
            for edge in self._outgoing.get(step_name, []):
                if edge.condition is None or edge.condition(state):
                    satisfied_predecessors[edge.target].add(step_name)
        ready = deque(self._initial_ready_steps(executed=executed, satisfied_predecessors=satisfied_predecessors))
        queued = set(ready)

        while ready:
            if self._parallel_execution:
                batch: list[str] = []
                while ready and len(batch) < self._max_concurrency:
                    batch.append(ready.popleft())
                results = await self._execute_batch(batch, state)
                for current_name, delta in zip(batch, results, strict=True):
                    queued.discard(current_name)
                    if delta:
                        state.update(delta)
                    completed_steps.append(current_name)
                    executed.add(current_name)
                    if self._checkpoint_store is not None:
                        await self._checkpoint_store.save(WorkflowCheckpoint(workflow_name=self.name, step_name=current_name, state=dict(state), completed_steps=tuple(completed_steps)))
                        checkpoints_written += 1
                    self._advance_ready(current_name, state, executed, queued, ready, satisfied_predecessors)
            else:
                current_name = ready.popleft()
                queued.discard(current_name)
                step = self._step_by_name[current_name]
                delta = await execute_step_handler(step.name, step.handler, state, retry_policy=step.retry_policy, timeout_seconds=step.timeout_seconds)
                if delta:
                    state.update(delta)
                completed_steps.append(current_name)
                executed.add(current_name)
                if self._checkpoint_store is not None:
                    await self._checkpoint_store.save(WorkflowCheckpoint(workflow_name=self.name, step_name=current_name, state=dict(state), completed_steps=tuple(completed_steps)))
                    checkpoints_written += 1
                self._advance_ready(current_name, state, executed, queued, ready, satisfied_predecessors)

        return GraphWorkflowResult(self.name, state, completed_steps, checkpoints_written, resumed_from_checkpoint)

    async def _execute_batch(self, batch: Sequence[str], state: dict[str, Any]) -> list[dict[str, Any]]:
        semaphore = asyncio.Semaphore(self._max_concurrency)

        async def run_step(name: str) -> dict[str, Any]:
            step = self._step_by_name[name]
            async with semaphore:
                return await execute_step_handler(step.name, step.handler, dict(state), retry_policy=step.retry_policy, timeout_seconds=step.timeout_seconds)

        return list(await asyncio.gather(*(run_step(name) for name in batch)))

    def _advance_ready(self, current_name: str, state: dict[str, Any], executed: set[str], queued: set[str], ready: deque[str], satisfied_predecessors: dict[str, set[str]]) -> None:
        for edge in self._outgoing.get(current_name, []):
            if edge.condition is not None and not edge.condition(state):
                continue
            satisfied_predecessors[edge.target].add(current_name)
            target_step = self._step_by_name[edge.target]
            predecessor_count = len(self._incoming.get(edge.target, set()))
            if target_step.join_policy.is_satisfied(completed_predecessors=len(satisfied_predecessors[edge.target]), total_predecessors=predecessor_count) and edge.target not in executed and edge.target not in queued:
                ready.append(edge.target)
                queued.add(edge.target)

    def _initial_ready_steps(self, *, executed: set[str], satisfied_predecessors: dict[str, set[str]]) -> list[str]:
        ready: list[str] = []
        for step in self.steps:
            if step.name in executed:
                continue
            predecessors = self._incoming.get(step.name, set())
            if not predecessors:
                ready.append(step.name)
                continue
            completed_predecessors = len(satisfied_predecessors.get(step.name, set()))
            if step.join_policy.is_satisfied(completed_predecessors=completed_predecessors, total_predecessors=len(predecessors)):
                ready.append(step.name)
        return ready


class GraphWorkflowBuilder:
    def __init__(self, name: str, *, checkpoint_store: CheckpointStore | None = None, parallel_execution: bool = False, max_concurrency: int | None = None) -> None:
        self._name = name
        self._steps: list[GraphStep] = []
        self._edges: list[GraphEdge] = []
        self._checkpoint_store = checkpoint_store
        self._parallel_execution = parallel_execution
        self._max_concurrency = max_concurrency

    def add_step(self, name: str, handler: WorkflowHandler, *, metadata: Mapping[str, Any] | None = None, join_policy: JoinPolicy | None = None, retry_policy: RetryPolicy | None = None, timeout_seconds: float | None = None) -> "GraphWorkflowBuilder":
        self._steps.append(GraphStep(name=name, handler=handler, metadata=metadata or {}, join_policy=join_policy or AllOfJoin(), retry_policy=retry_policy or RetryPolicy(), timeout_seconds=timeout_seconds))
        return self

    def add_edge(self, source: str, target: str, *, condition: StatePredicate | None = None) -> "GraphWorkflowBuilder":
        self._edges.append(GraphEdge(source=source, target=target, condition=condition))
        return self

    def add_fan_out(self, source: str, targets: Iterable[str], *, condition: StatePredicate | None = None) -> "GraphWorkflowBuilder":
        for target in targets:
            self.add_edge(source, target, condition=condition)
        return self

    def add_branch(self, source: str, when_true: str, when_false: str, *, predicate: StatePredicate) -> "GraphWorkflowBuilder":
        self.add_edge(source, when_true, condition=predicate)
        self.add_edge(source, when_false, condition=lambda state: not predicate(state))
        return self

    def extend_steps(self, steps: Iterable[GraphStep]) -> "GraphWorkflowBuilder":
        self._steps.extend(steps)
        return self

    def enable_parallel_execution(self, *, max_concurrency: int | None = None) -> "GraphWorkflowBuilder":
        self._parallel_execution = True
        self._max_concurrency = max_concurrency
        return self

    def build(self) -> GraphWorkflow:
        return GraphWorkflow(self._name, self._steps, self._edges, checkpoint_store=self._checkpoint_store, parallel_execution=self._parallel_execution, max_concurrency=self._max_concurrency)
