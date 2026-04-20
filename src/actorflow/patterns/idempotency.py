from __future__ import annotations

from typing import Any

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter


class InMemoryIdempotencyStore:
    def __init__(self) -> None:
        self._keys: set[str] = set()

    def contains(self, key: str) -> bool:
        return key in self._keys

    def add(self, key: str) -> None:
        self._keys.add(key)


class IdempotencyMiddleware(MiddlewareAdapter):
    def __init__(self, store: InMemoryIdempotencyStore | None = None) -> None:
        self._store = store or InMemoryIdempotencyStore()

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        key = self._key_for(msg)
        if self._store.contains(key):
            ctx.system.event_stream.emit(
                ctx.system.make_runtime_event(
                    "message.duplicate_skipped",
                    actor_id=ctx.actor_id,
                    message=msg,
                    details={"idempotency_key": key},
                )
            )
            return False
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        self._store.add(self._key_for(msg))

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        return ErrorDirective()

    @staticmethod
    def _key_for(msg: MessageEnvelope[Any]) -> str:
        header_key = msg.headers.get("idempotency_key")
        return str(header_key or msg.message_id)
