from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Mapping

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter

Validator = Callable[[MessageEnvelope[Any]], bool]


@dataclass(slots=True)
class ValidationFailure:
    message_type: str
    reason: str
    actor_id: str


class MessageValidationMiddleware(MiddlewareAdapter):
    def __init__(self, validators: Mapping[str, Validator] | None = None) -> None:
        self._validators = dict(validators or {})
        self.failures: list[ValidationFailure] = []

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        validator = self._validators.get(msg.message_type)
        if validator is None:
            return True
        valid = validator(msg)
        if valid:
            return True
        failure = ValidationFailure(message_type=msg.message_type, reason="validator-returned-false", actor_id=ctx.actor_id)
        self.failures.append(failure)
        ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, "validation-failed")
        ctx.system.event_stream.emit(
            ctx.system.make_runtime_event(
                "message.validation_failed",
                actor_id=ctx.actor_id,
                message=msg,
                details={"reason": failure.reason},
            )
        )
        return False

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        return ErrorDirective()
