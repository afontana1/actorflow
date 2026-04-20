import asyncio

from actorflow.core.ref import ActorRef
from actorflow.runtime.scheduler import DeadlineScheduler, FairScheduler, PriorityScheduler, SchedulingHint


def test_fair_scheduler_contract_returns_enqueued_item() -> None:
    async def run() -> None:
        scheduler = FairScheduler()
        ref = ActorRef("a")
        scheduler.mark_runnable(ref)
        assert await scheduler.next_runnable() == ref

    asyncio.run(run())


def test_priority_scheduler_prefers_higher_priority_hint() -> None:
    async def run() -> None:
        scheduler = PriorityScheduler()
        low = ActorRef("low")
        high = ActorRef("high")
        scheduler.mark_runnable(low, hint=SchedulingHint(priority=1))
        scheduler.mark_runnable(high, hint=SchedulingHint(priority=10))
        assert await scheduler.next_runnable() == high
        assert await scheduler.next_runnable() == low

    asyncio.run(run())


def test_deadline_scheduler_waits_until_ready() -> None:
    async def run() -> None:
        scheduler = DeadlineScheduler()
        now = asyncio.get_running_loop().time()
        ready_now = ActorRef("now")
        ready_later = ActorRef("later")
        scheduler.mark_runnable(ready_later, hint=SchedulingHint(ready_at_ns=int((now + 0.05) * 1_000_000_000)))
        scheduler.mark_runnable(ready_now)
        assert await scheduler.next_runnable() == ready_now
        assert await scheduler.next_runnable() is None

    asyncio.run(run())
