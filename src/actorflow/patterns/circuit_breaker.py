from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter


@dataclass(slots=True)
class CircuitState:
    failures: int = 0
    open: bool = False


class CircuitBreakerMiddleware(MiddlewareAdapter):
    def __init__(self, *, failure_threshold: int = 3) -> None:
        self._failure_threshold = failure_threshold
        self._state_by_actor: dict[str, CircuitState] = {}

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        state = self._state_by_actor.setdefault(ctx.actor_id, CircuitState())
        if state.open:
            ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, "circuit-open")
            return False
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        state = self._state_by_actor.setdefault(ctx.actor_id, CircuitState())
        state.failures = 0
        state.open = False

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        state = self._state_by_actor.setdefault(ctx.actor_id, CircuitState())
        state.failures += 1
        if state.failures >= self._failure_threshold:
            state.open = True
        return ErrorDirective()
