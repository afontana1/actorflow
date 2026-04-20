from __future__ import annotations

import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter

_current_trace_id: ContextVar[str | None] = ContextVar("actorflow_trace_id", default=None)
_current_span_id: ContextVar[str | None] = ContextVar("actorflow_span_id", default=None)


@dataclass(frozen=True, slots=True)
class TraceContext:
    trace_id: str
    span_id: str
    parent_span_id: str | None = None


class TracingMiddleware(MiddlewareAdapter):
    def __init__(self) -> None:
        self._tokens: dict[str, tuple[Any, Any]] = {}
        self._trace_by_message: dict[str, str] = {}

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        trace_id = str(msg.headers.get("trace_id") or uuid.uuid4())
        parent_span_id = msg.headers.get("span_id")
        span_id = str(uuid.uuid4())
        trace_ctx = TraceContext(
            trace_id=trace_id,
            span_id=span_id,
            parent_span_id=str(parent_span_id) if parent_span_id else None,
        )
        ctx.system.event_stream.emit(
            ctx.system.make_runtime_event(
                "trace.started",
                actor_id=ctx.actor_id,
                message=msg,
                details={
                    "trace_id": trace_ctx.trace_id,
                    "span_id": trace_ctx.span_id,
                    "parent_span_id": trace_ctx.parent_span_id,
                },
            )
        )
        token1 = _current_trace_id.set(trace_ctx.trace_id)
        token2 = _current_span_id.set(trace_ctx.span_id)
        self._tokens[msg.message_id] = (token1, token2)
        self._trace_by_message[msg.message_id] = trace_ctx.trace_id
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        trace_id = self._trace_by_message.get(msg.message_id)
        self._reset(msg.message_id)
        ctx.system.event_stream.emit(
            ctx.system.make_runtime_event(
                "trace.finished",
                actor_id=ctx.actor_id,
                message=msg,
                details={"trace_id": trace_id},
            )
        )

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        trace_id = self._trace_by_message.get(msg.message_id)
        ctx.system.event_stream.emit(
            ctx.system.make_runtime_event(
                "trace.failed",
                actor_id=ctx.actor_id,
                message=msg,
                details={"trace_id": trace_id, "error": type(exc).__name__},
            )
        )
        self._reset(msg.message_id)
        return ErrorDirective()

    def _reset(self, message_id: str) -> None:
        tokens = self._tokens.pop(message_id, None)
        self._trace_by_message.pop(message_id, None)
        if tokens is None:
            return
        token1, token2 = tokens
        _current_trace_id.reset(token1)
        _current_span_id.reset(token2)


def current_trace_id() -> str | None:
    return _current_trace_id.get()


def current_span_id() -> str | None:
    return _current_span_id.get()
