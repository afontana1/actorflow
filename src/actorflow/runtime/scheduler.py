from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass
import heapq
from itertools import count
from typing import Protocol

from actorflow.core.ref import ActorRef


@dataclass(frozen=True, slots=True)
class SchedulingHint:
    priority: int = 0
    ready_at_ns: int | None = None


class Scheduler(Protocol):
    def mark_runnable(self, ref: ActorRef, *, hint: SchedulingHint | None = None) -> None: ...
    async def next_runnable(self) -> ActorRef | None: ...


class FairScheduler:
    """FIFO scheduler with deduplication.

    Each actor appears at most once in the ready queue at a time. This avoids
    pathological queue growth when many messages arrive for the same actor while
    it is already runnable.
    """

    def __init__(self) -> None:
        self._ready: deque[ActorRef] = deque()
        self._queued: set[ActorRef] = set()

    def mark_runnable(self, ref: ActorRef, *, hint: SchedulingHint | None = None) -> None:
        if ref in self._queued:
            return
        self._queued.add(ref)
        self._ready.append(ref)

    async def next_runnable(self) -> ActorRef | None:
        if not self._ready:
            return None
        ref = self._ready.popleft()
        self._queued.discard(ref)
        return ref


class PriorityScheduler:
    """Priority-aware scheduler for runnable actors.

    Higher-priority actors are selected first. The scheduler deduplicates actor
    refs and keeps the highest known priority hint for a queued actor.
    """

    def __init__(self) -> None:
        self._heap: list[tuple[int, int, ActorRef]] = []
        self._sequence = count()
        self._active_hints: dict[ActorRef, SchedulingHint] = {}

    def mark_runnable(self, ref: ActorRef, *, hint: SchedulingHint | None = None) -> None:
        next_hint = hint or SchedulingHint()
        current = self._active_hints.get(ref)
        if current is not None and current.priority >= next_hint.priority:
            return
        self._active_hints[ref] = next_hint
        heapq.heappush(self._heap, (-next_hint.priority, next(self._sequence), ref))

    async def next_runnable(self) -> ActorRef | None:
        while self._heap:
            neg_priority, _, ref = heapq.heappop(self._heap)
            current = self._active_hints.get(ref)
            if current is None:
                continue
            if current.priority != -neg_priority:
                continue
            del self._active_hints[ref]
            return ref
        return None


class DeadlineScheduler:
    """Deadline-aware scheduler.

    Actors become runnable at or after their hinted ``ready_at_ns`` value. Among
    runnable actors, higher priority is preferred; ties break by earliest ready
    time and insertion order.
    """

    def __init__(self) -> None:
        self._heap: list[tuple[int, int, int, ActorRef]] = []
        self._sequence = count()
        self._active_hints: dict[ActorRef, SchedulingHint] = {}

    def mark_runnable(self, ref: ActorRef, *, hint: SchedulingHint | None = None) -> None:
        next_hint = hint or SchedulingHint()
        ready_at_ns = next_hint.ready_at_ns or time.monotonic_ns()
        normalized = SchedulingHint(priority=next_hint.priority, ready_at_ns=ready_at_ns)
        current = self._active_hints.get(ref)
        if current is not None:
            current_ready = current.ready_at_ns or 0
            if current_ready <= ready_at_ns and current.priority >= normalized.priority:
                return
        self._active_hints[ref] = normalized
        heapq.heappush(self._heap, (ready_at_ns, -normalized.priority, next(self._sequence), ref))

    async def next_runnable(self) -> ActorRef | None:
        now = time.monotonic_ns()
        deferred: list[tuple[int, int, int, ActorRef]] = []
        selected: ActorRef | None = None
        while self._heap:
            ready_at_ns, neg_priority, sequence, ref = heapq.heappop(self._heap)
            current = self._active_hints.get(ref)
            if current is None:
                continue
            if current.ready_at_ns != ready_at_ns or current.priority != -neg_priority:
                continue
            if ready_at_ns > now:
                deferred.append((ready_at_ns, neg_priority, sequence, ref))
                continue
            del self._active_hints[ref]
            selected = ref
            break
        for item in deferred:
            heapq.heappush(self._heap, item)
        return selected
