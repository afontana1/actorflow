from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Sequence

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef


@dataclass(frozen=True, slots=True)
class BroadcastRouteResult:
    delivered_to: tuple[ActorRef, ...]


class BroadcastRouter:
    def __init__(self, send_callable, targets: Iterable[ActorRef] | None = None) -> None:
        self._send = send_callable
        self._targets: list[ActorRef] = []
        for target in targets or ():
            self.add_target(target)

    def add_target(self, ref: ActorRef) -> None:
        if ref not in self._targets:
            self._targets.append(ref)

    def remove_target(self, ref: ActorRef) -> None:
        self._targets = [target for target in self._targets if target != ref]

    @property
    def targets(self) -> Sequence[ActorRef]:
        return tuple(self._targets)

    async def route(self, envelope: MessageEnvelope[Any], *, exclude: Iterable[ActorRef] | None = None) -> BroadcastRouteResult:
        excluded = set(exclude or ())
        delivered: list[ActorRef] = []
        for ref in self._targets:
            if ref in excluded:
                continue
            await self._send(ref, envelope)
            delivered.append(ref)
        return BroadcastRouteResult(delivered_to=tuple(delivered))
