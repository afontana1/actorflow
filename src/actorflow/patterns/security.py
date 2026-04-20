from __future__ import annotations

import hashlib
import hmac
import json
from dataclasses import dataclass
from typing import Any, Callable, Mapping

from actorflow.core.context import ActorContext
from actorflow.core.message import MessageEnvelope
from actorflow.patterns.middleware import ErrorDirective, MiddlewareAdapter

TokenValidator = Callable[[str | None, MessageEnvelope[Any]], bool]


def _canonical_payload(msg: MessageEnvelope[Any]) -> bytes:
    payload = {
        'message_id': msg.message_id,
        'message_type': msg.message_type,
        'payload': msg.payload,
        'sender': msg.sender,
        'correlation_id': msg.correlation_id,
        'causation_id': msg.causation_id,
        'reply_to': msg.reply_to,
        'priority': msg.priority,
        'timestamp_ns': msg.timestamp_ns,
    }
    return json.dumps(payload, sort_keys=True, separators=(',', ':')).encode('utf-8')


def sign_envelope(msg: MessageEnvelope[Any], secret: str) -> str:
    return hmac.new(secret.encode('utf-8'), _canonical_payload(msg), hashlib.sha256).hexdigest()


def verify_envelope_signature(msg: MessageEnvelope[Any], secret: str, signature: str | None) -> bool:
    if signature is None:
        return False
    return hmac.compare_digest(sign_envelope(msg, secret), signature)


class HeaderTokenAuthMiddleware(MiddlewareAdapter):
    def __init__(self, *, validator: TokenValidator | None = None, header_name: str = "auth_token", required: bool = True) -> None:
        self._validator = validator or (lambda token, msg: token == "actorflow-dev-token")
        self._header_name = header_name
        self._required = required

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        token = msg.headers.get(self._header_name)
        if token is None and not self._required:
            return True
        if self._validator(None if token is None else str(token), msg):
            return True
        ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, "auth-failed")
        ctx.system.event_stream.emit(
            ctx.system.make_runtime_event(
                "message.auth_failed",
                actor_id=ctx.actor_id,
                message=msg,
                details={"header": self._header_name},
            )
        )
        return False

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        return ErrorDirective()


class SignedMessageAuthMiddleware(MiddlewareAdapter):
    def __init__(self, secret: str, *, signature_header: str = 'signature', required: bool = True) -> None:
        self._secret = secret
        self._signature_header = signature_header
        self._required = required

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        signature = msg.headers.get(self._signature_header)
        if signature is None and not self._required:
            return True
        if verify_envelope_signature(msg, self._secret, None if signature is None else str(signature)):
            return True
        ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, 'signature-invalid')
        ctx.system.event_stream.emit(ctx.system.make_runtime_event('message.signature_invalid', actor_id=ctx.actor_id, message=msg))
        return False

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        return ErrorDirective()


@dataclass(frozen=True, slots=True)
class CapabilityPolicy:
    allowed_message_types: frozenset[str] = frozenset()
    required_capabilities: frozenset[str] = frozenset()


class CapabilityAuthorizationMiddleware(MiddlewareAdapter):
    def __init__(self, policies: Mapping[str, CapabilityPolicy], *, capabilities_header: str = 'capabilities') -> None:
        self._policies = dict(policies)
        self._capabilities_header = capabilities_header

    async def before_receive(self, ctx: ActorContext, msg: MessageEnvelope[Any]) -> bool:
        policy = self._policies.get(ctx.actor_id)
        if policy is None:
            return True
        if policy.allowed_message_types and msg.message_type not in policy.allowed_message_types:
            ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, 'authorization-failed')
            ctx.system.event_stream.emit(ctx.system.make_runtime_event('message.authorization_failed', actor_id=ctx.actor_id, message=msg, details={'reason': 'message-type-not-allowed'}))
            return False
        raw_caps = msg.headers.get(self._capabilities_header, ())
        if isinstance(raw_caps, str):
            supplied = {item.strip() for item in raw_caps.split(',') if item.strip()}
        else:
            supplied = {str(item) for item in raw_caps}
        if policy.required_capabilities and not policy.required_capabilities.issubset(supplied):
            ctx.system.dead_letters.add_dead_letter(ctx.actor_id, msg, 'authorization-failed')
            ctx.system.event_stream.emit(ctx.system.make_runtime_event('message.authorization_failed', actor_id=ctx.actor_id, message=msg, details={'reason': 'capability-missing'}))
            return False
        return True

    async def on_error(self, ctx: ActorContext, msg: MessageEnvelope[Any], exc: Exception) -> ErrorDirective:
        return ErrorDirective()
