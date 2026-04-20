from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Sequence

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef

RoutePredicate = Callable[[MessageEnvelope[Any]], bool]


@dataclass(frozen=True, slots=True)
class RouteRule:
    name: str
    predicate: RoutePredicate
    targets: tuple[ActorRef, ...]
    stop_after_match: bool = True


@dataclass(frozen=True, slots=True)
class ContentRouteResult:
    matched_rules: tuple[str, ...] = field(default_factory=tuple)
    delivered_to: tuple[ActorRef, ...] = field(default_factory=tuple)


class ContentBasedRouter:
    def __init__(
        self,
        send_callable,
        rules: Iterable[RouteRule] | None = None,
        *,
        default_targets: Iterable[ActorRef] | None = None,
        deduplicate_targets: bool = True,
    ) -> None:
        self._send = send_callable
        self._rules: list[RouteRule] = list(rules or ())
        self._default_targets: tuple[ActorRef, ...] = tuple(default_targets or ())
        self._deduplicate_targets = deduplicate_targets

    def add_rule(self, rule: RouteRule) -> None:
        self._rules.append(rule)

    @property
    def rules(self) -> Sequence[RouteRule]:
        return tuple(self._rules)

    async def route(self, envelope: MessageEnvelope[Any]) -> ContentRouteResult:
        delivered: list[ActorRef] = []
        seen: set[ActorRef] = set()
        matched_rules: list[str] = []
        matched = False
        for rule in self._rules:
            if not rule.predicate(envelope):
                continue
            matched = True
            matched_rules.append(rule.name)
            for target in rule.targets:
                if self._deduplicate_targets and target in seen:
                    continue
                await self._send(target, envelope)
                delivered.append(target)
                seen.add(target)
            if rule.stop_after_match:
                break
        if not matched:
            for target in self._default_targets:
                if self._deduplicate_targets and target in seen:
                    continue
                await self._send(target, envelope)
                delivered.append(target)
                seen.add(target)
        return ContentRouteResult(matched_rules=tuple(matched_rules), delivered_to=tuple(delivered))
