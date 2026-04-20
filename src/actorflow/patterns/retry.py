from __future__ import annotations

from typing import Any

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter


class RetryMiddleware(MiddlewareAdapter):
    def __init__(self, *, max_attempts: int = 3, base_delay_seconds: float = 0.0, backoff_multiplier: float = 2.0) -> None:
        self._max_attempts = max_attempts
        self._base_delay_seconds = base_delay_seconds
        self._backoff_multiplier = backoff_multiplier

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        attempt = int(msg.headers.get("retry_attempt", 0))
        max_attempts = int(msg.headers.get("max_attempts", self._max_attempts))
        if attempt >= max_attempts:
            return ErrorDirective()
        next_attempt = attempt + 1
        delay = self._base_delay_seconds * (self._backoff_multiplier ** max(next_attempt - 1, 0))
        retried = MessageEnvelope(
            message_id=msg.message_id,
            message_type=msg.message_type,
            payload=msg.payload,
            sender=msg.sender,
            recipient=msg.recipient,
            correlation_id=msg.correlation_id,
            causation_id=msg.causation_id,
            reply_to=msg.reply_to,
            priority=msg.priority,
            timestamp_ns=msg.timestamp_ns,
            headers={**dict(msg.headers), "retry_attempt": next_attempt, "max_attempts": max_attempts},
        )
        await ctx.system.send_after(delay, ctx.self_ref, retried)
        ctx.system.event_stream.emit(
            ctx.system.make_runtime_event(
                "message.retry_scheduled",
                actor_id=ctx.actor_id,
                message=msg,
                details={"retry_attempt": next_attempt, "delay_seconds": delay, "error": type(exc).__name__},
            )
        )
        return ErrorDirective(handled=True, stop_processing=True)
