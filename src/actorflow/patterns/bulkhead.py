from __future__ import annotations

import asyncio
from typing import Any

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter


class BulkheadMiddleware(MiddlewareAdapter):
    def __init__(self, *, max_in_flight: int = 1) -> None:
        self._semaphore = asyncio.Semaphore(max_in_flight)
        self._held_by_message: set[str] = set()

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        if self._semaphore.locked() and self._semaphore._value <= 0:  # type: ignore[attr-defined]
            ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, "bulkhead-full")
            return False
        await self._semaphore.acquire()
        self._held_by_message.add(msg.message_id)
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        self._release(msg.message_id)

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        self._release(msg.message_id)
        return ErrorDirective()

    def _release(self, message_id: str) -> None:
        if message_id in self._held_by_message:
            self._held_by_message.remove(message_id)
            self._semaphore.release()
