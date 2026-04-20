from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope


@dataclass(slots=True)
class ErrorDirective:
    handled: bool = False
    stop_processing: bool = False


class Middleware(Protocol):
    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool: ...
    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None: ...
    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective: ...


class MiddlewareAdapter:
    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        return None

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        return ErrorDirective()


class MiddlewareChain:
    def __init__(self, middlewares: list[Middleware] | None = None) -> None:
        self._middlewares = list(middlewares or [])

    @property
    def middlewares(self) -> tuple[Middleware, ...]:
        return tuple(self._middlewares)

    def add(self, middleware: Middleware) -> None:
        self._middlewares.append(middleware)

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        for middleware in self._middlewares:
            should_continue = await middleware.before_receive(ctx, msg)
            if not should_continue:
                return False
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        for middleware in reversed(self._middlewares):
            await middleware.after_receive(ctx, msg)

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        final = ErrorDirective()
        for middleware in reversed(self._middlewares):
            directive = await middleware.on_error(ctx, msg, exc)
            final.handled = final.handled or directive.handled
            final.stop_processing = final.stop_processing or directive.stop_processing
            if directive.handled:
                break
        return final
