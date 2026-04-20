from __future__ import annotations

import asyncio
import statistics
import time
from dataclasses import dataclass
from pathlib import Path

from actorflow.core.actor import BaseActor
from actorflow.core.message import MessageEnvelope
from actorflow.mailbox.durable import DurableMailbox
from actorflow.runtime.system import ActorSystem
from actorflow.state.eventsourced import FileEventStore
from actorflow.workflow.graph import GraphWorkflowBuilder


@dataclass(frozen=True, slots=True)
class BenchmarkResult:
    name: str
    iterations: int
    duration_seconds: float

    @property
    def ops_per_second(self) -> float:
        if self.duration_seconds == 0:
            return float('inf')
        return self.iterations / self.duration_seconds


class _SinkActor(BaseActor):
    def __init__(self) -> None:
        self.count = 0

    async def on_receive(self, ctx, msg):
        self.count += 1


async def benchmark_local_send(iterations: int = 1000) -> BenchmarkResult:
    actor = _SinkActor()
    system = ActorSystem(auto_drain=False)
    ref = await system.spawn(actor, name='bench-sink')
    start = time.perf_counter()
    for i in range(iterations):
        await system.send(ref, MessageEnvelope.make(i, message_type='Bench'))
    await system.drain()
    duration = time.perf_counter() - start
    await system.shutdown()
    return BenchmarkResult('local_send', iterations, duration)


def benchmark_durable_mailbox(path: str | Path, iterations: int = 1000) -> BenchmarkResult:
    mailbox = DurableMailbox(path)
    mailbox.push_many(MessageEnvelope.make({'n': i}, message_type='BenchMailbox') for i in range(iterations))
    start = time.perf_counter()
    mailbox.pop_many(iterations)
    duration = time.perf_counter() - start
    return BenchmarkResult('durable_mailbox', iterations, duration)


async def benchmark_event_store(path: str | Path, iterations: int = 1000) -> BenchmarkResult:
    store = FileEventStore(path)
    start = time.perf_counter()
    for i in range(iterations):
        await store.append('bench-stream', 'BenchEvent', {'n': i})
    await store.load_stream('bench-stream')
    duration = time.perf_counter() - start
    return BenchmarkResult('event_store', iterations, duration)


async def benchmark_parallel_graph(iterations: int = 50) -> BenchmarkResult:
    async def slow_add(state):
        await asyncio.sleep(0.001)
        return {'value': state.get('value', 0) + 1}

    workflow = (
        GraphWorkflowBuilder('bench-graph')
        .add_step('start', lambda state: {'value': 0})
        .add_step('a', slow_add)
        .add_step('b', slow_add)
        .add_step('c', slow_add)
        .add_fan_out('start', ['a', 'b', 'c'])
        .enable_parallel_execution(max_concurrency=3)
        .build()
    )
    samples: list[float] = []
    for _ in range(iterations):
        start = time.perf_counter()
        await workflow.run()
        samples.append(time.perf_counter() - start)
    return BenchmarkResult('parallel_graph', iterations, statistics.mean(samples))
