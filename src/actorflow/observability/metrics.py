from __future__ import annotations

import time
from collections import Counter
from typing import Any

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter


class InMemoryMetrics:
    def __init__(self) -> None:
        self.counters: Counter[str] = Counter()
        self.timings_ms: dict[str, list[float]] = {}
        self.gauges: dict[str, float] = {}

    def increment(self, name: str, value: int = 1) -> None:
        self.counters[name] += value

    def observe_ms(self, name: str, value: float) -> None:
        self.timings_ms.setdefault(name, []).append(value)

    def set_gauge(self, name: str, value: float) -> None:
        self.gauges[name] = value

    def count(self, name: str) -> int:
        return self.counters[name]


class MetricsMiddleware(MiddlewareAdapter):
    def __init__(self, metrics: InMemoryMetrics | None = None) -> None:
        self.metrics = metrics or InMemoryMetrics()
        self._started_at_ns: dict[str, int] = {}

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        self.metrics.increment("messages.received")
        self.metrics.increment(f"actor.{ctx.actor_id}.received")
        self.metrics.set_gauge(f"actor.{ctx.actor_id}.mailbox_depth", float(ctx.system.registry.get(ctx.self_ref).mailbox.size()))
        self._started_at_ns[msg.message_id] = time.perf_counter_ns()
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        self.metrics.increment("messages.succeeded")
        self.metrics.increment(f"actor.{ctx.actor_id}.succeeded")
        started = self._started_at_ns.pop(msg.message_id, None)
        if started is not None:
            elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            self.metrics.observe_ms("messages.processing_ms", elapsed_ms)
            self.metrics.observe_ms(f"actor.{ctx.actor_id}.processing_ms", elapsed_ms)
        self.metrics.set_gauge(f"actor.{ctx.actor_id}.mailbox_depth", float(ctx.system.registry.get(ctx.self_ref).mailbox.size()))

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        self.metrics.increment("messages.failed")
        self.metrics.increment(f"actor.{ctx.actor_id}.failed")
        started = self._started_at_ns.pop(msg.message_id, None)
        if started is not None:
            elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            self.metrics.observe_ms("messages.failed_processing_ms", elapsed_ms)
        self.metrics.set_gauge(f"actor.{ctx.actor_id}.mailbox_depth", float(ctx.system.registry.get(ctx.self_ref).mailbox.size()))
        return ErrorDirective()
