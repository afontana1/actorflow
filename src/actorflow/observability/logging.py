from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.observability.tracing import current_span_id, current_trace_id
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter


class JsonLineFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            'timestamp': datetime.now(UTC).isoformat(),
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage(),
            'actor_id': getattr(record, 'actor_id', None),
            'message_id': getattr(record, 'message_id', None),
            'message_type': getattr(record, 'message_type', None),
            'trace_id': getattr(record, 'trace_id', None),
            'span_id': getattr(record, 'span_id', None),
        }
        if record.exc_info:
            payload['exception'] = self.formatException(record.exc_info)
        return json.dumps(payload, sort_keys=True)


class LoggingMiddleware(MiddlewareAdapter):
    def __init__(self, logger: logging.Logger | None = None) -> None:
        self._logger = logger or logging.getLogger("actorflow.runtime")

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        self._logger.info(
            "actor.receive.start",
            extra={
                "actor_id": ctx.actor_id,
                "message_id": msg.message_id,
                "message_type": msg.message_type,
                'trace_id': current_trace_id(),
                'span_id': current_span_id(),
            },
        )
        return True

    async def after_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> None:
        self._logger.info(
            "actor.receive.ok",
            extra={
                "actor_id": ctx.actor_id,
                "message_id": msg.message_id,
                "message_type": msg.message_type,
                'trace_id': current_trace_id(),
                'span_id': current_span_id(),
            },
        )

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        self._logger.exception(
            "actor.receive.error",
            extra={
                "actor_id": ctx.actor_id,
                "message_id": msg.message_id,
                "message_type": msg.message_type,
                'trace_id': current_trace_id(),
                'span_id': current_span_id(),
            },
        )
        return ErrorDirective()
