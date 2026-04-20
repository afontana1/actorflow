from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef
from actorflow.patterns.observer import ObserverRegistry


@dataclass(frozen=True, slots=True)
class TopicPublishResult:
    topic: str
    delivered_to: tuple[ActorRef, ...]


class TopicPubSubRouter:
    """Topic-based publish/subscribe router.

    The router owns a small observer registry so it can be used independently of
    :class:`actorflow.runtime.system.ActorSystem.publish`. This makes it useful
    in tests and in workflow helpers that want explicit routing objects.
    """

    def __init__(self, send_callable, registry: ObserverRegistry | None = None) -> None:
        self._send = send_callable
        self._registry = registry or ObserverRegistry()

    def subscribe(self, topic: str, ref: ActorRef) -> None:
        self._registry.subscribe(topic, ref)

    def unsubscribe(self, topic: str, ref: ActorRef) -> None:
        self._registry.unsubscribe(topic, ref)

    def subscribers(self, topic: str) -> tuple[ActorRef, ...]:
        return tuple(self._registry.subscribers(topic))

    async def route(self, topic: str, envelope: MessageEnvelope[Any], *, exclude: Iterable[ActorRef] | None = None) -> TopicPublishResult:
        excluded = set(exclude or ())
        delivered: list[ActorRef] = []
        for ref in self._registry.subscribers(topic):
            if ref in excluded:
                continue
            await self._send(ref, envelope)
            delivered.append(ref)
        return TopicPublishResult(topic=topic, delivered_to=tuple(delivered))
