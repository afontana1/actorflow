from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef


@dataclass(frozen=True, slots=True)
class DirectRouteResult:
    target: ActorRef


class DirectRouter:
    """Point-to-point router.

    This is the simplest routing policy: every message is delivered to exactly
    one known target. It is useful for explicit command-style delivery and as a
    small adapter when workflows need to hand off to a single actor.
    """

    def __init__(self, send_callable, target: ActorRef) -> None:
        self._send = send_callable
        self._target = target

    @property
    def target(self) -> ActorRef:
        return self._target

    async def route(self, envelope: MessageEnvelope[Any]) -> DirectRouteResult:
        await self._send(self._target, envelope)
        return DirectRouteResult(target=self._target)
