from __future__ import annotations

import asyncio
import heapq
import itertools
from dataclasses import dataclass
from typing import Any

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.runtime.clock import Clock, RealClock


@dataclass(frozen=True, slots=True)
class ScheduledMessage:
    due_at: float
    recipient: ActorRef
    envelope: MessageEnvelope[Any]


class TimerScheduler:
    def __init__(self, system: Any, *, clock: Clock | None = None) -> None:
        self._system = system
        self._clock = clock or RealClock()
        self._heap: list[tuple[float, int, ScheduledMessage]] = []
        self._sequence = itertools.count()
        self._task: asyncio.Task[None] | None = None
        self._closed = False

    def schedule(self, delay_seconds: float, recipient: ActorRef, envelope: MessageEnvelope[Any]) -> ScheduledMessage:
        if delay_seconds < 0:
            raise ValueError("delay_seconds must be >= 0")
        scheduled = ScheduledMessage(
            due_at=self._clock.now() + delay_seconds,
            recipient=recipient,
            envelope=envelope,
        )
        heapq.heappush(self._heap, (scheduled.due_at, next(self._sequence), scheduled))
        self._ensure_runner()
        return scheduled

    def pending_count(self) -> int:
        return len(self._heap)

    async def close(self) -> None:
        self._closed = True
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    def _ensure_runner(self) -> None:
        if self._closed:
            return
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="actorflow-timer-scheduler")

    async def _run(self) -> None:
        try:
            while not self._closed:
                if not self._heap:
                    return
                due_at, _, _ = self._heap[0]
                delay = max(0.0, due_at - self._clock.now())
                if delay > 0:
                    await asyncio.sleep(delay)
                    continue
                _, _, scheduled = heapq.heappop(self._heap)
                await self._system.send(scheduled.recipient, scheduled.envelope)
        finally:
            self._task = None
            if self._heap and not self._closed:
                self._ensure_runner()
