from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Generic, Mapping, TypeVar

PayloadT = TypeVar("PayloadT")


@dataclass(frozen=True, slots=True)
class MessageEnvelope(Generic[PayloadT]):
    message_id: str
    message_type: str
    payload: PayloadT
    sender: str | None = None
    recipient: str | None = None
    correlation_id: str | None = None
    causation_id: str | None = None
    reply_to: str | None = None
    priority: int = 0
    timestamp_ns: int = field(default_factory=time.time_ns)
    headers: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def make(cls, payload: PayloadT, **kwargs: Any) -> "MessageEnvelope[PayloadT]":
        return cls(
            message_id=str(uuid.uuid4()),
            message_type=kwargs.pop("message_type", None) or type(payload).__name__,
            payload=payload,
            sender=kwargs.pop("sender", None),
            recipient=kwargs.pop("recipient", None),
            correlation_id=kwargs.pop("correlation_id", None),
            causation_id=kwargs.pop("causation_id", None),
            reply_to=kwargs.pop("reply_to", None),
            priority=kwargs.pop("priority", 0),
            headers=kwargs.pop("headers", {}) or {},
        )
