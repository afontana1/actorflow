from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Iterable

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef

EdgePredicate = Callable[[dict[str, Any]], bool]


@dataclass(frozen=True, slots=True)
class WorkflowRoute:
    source: str
    target: ActorRef
    condition: EdgePredicate | None = None


@dataclass(frozen=True, slots=True)
class WorkflowRouteResult:
    source: str
    delivered_to: tuple[ActorRef, ...]


class WorkflowRouter:
    def __init__(self, send_callable, routes: Iterable[WorkflowRoute] | None = None) -> None:
        self._send = send_callable
        self._routes: list[WorkflowRoute] = list(routes or ())

    def add_route(self, route: WorkflowRoute) -> None:
        self._routes.append(route)

    async def route(self, source: str, state: dict[str, Any], envelope: MessageEnvelope[Any]) -> WorkflowRouteResult:
        delivered: list[ActorRef] = []
        seen: set[ActorRef] = set()
        for route in self._routes:
            if route.source != source:
                continue
            if route.condition is not None and not route.condition(state):
                continue
            if route.target in seen:
                continue
            await self._send(route.target, envelope)
            delivered.append(route.target)
            seen.add(route.target)
        return WorkflowRouteResult(source=source, delivered_to=tuple(delivered))
