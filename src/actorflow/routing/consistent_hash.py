from __future__ import annotations

import bisect
import hashlib
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Sequence

from actorflow.core.message import MessageEnvelope
from actorflow.core.ref import ActorRef

HashKeyFn = Callable[[MessageEnvelope[Any]], str]


@dataclass(frozen=True, slots=True)
class ConsistentHashRouteResult:
    key: str
    target: ActorRef


class ConsistentHashRouter:
    def __init__(
        self,
        send_callable,
        nodes: Iterable[ActorRef] | None = None,
        *,
        replicas: int = 32,
        key_fn: HashKeyFn | None = None,
    ) -> None:
        if replicas <= 0:
            raise ValueError("replicas must be positive")
        self._send = send_callable
        self._replicas = replicas
        self._key_fn = key_fn or self._default_key_fn
        self._nodes: list[ActorRef] = []
        self._ring_positions: list[int] = []
        self._ring_refs: list[ActorRef] = []
        for node in nodes or ():
            self.add_node(node)

    def _hash_value(self, value: str) -> int:
        return int(hashlib.sha256(value.encode("utf-8")).hexdigest(), 16)

    def _default_key_fn(self, envelope: MessageEnvelope[Any]) -> str:
        if "routing_key" in envelope.headers:
            return str(envelope.headers["routing_key"])
        return str(envelope.payload)

    def add_node(self, ref: ActorRef) -> None:
        if ref in self._nodes:
            return
        self._nodes.append(ref)
        for replica in range(self._replicas):
            position = self._hash_value(f"{ref.actor_id}:{replica}")
            index = bisect.bisect(self._ring_positions, position)
            self._ring_positions.insert(index, position)
            self._ring_refs.insert(index, ref)

    def remove_node(self, ref: ActorRef) -> None:
        if ref not in self._nodes:
            return
        self._nodes.remove(ref)
        kept_positions: list[int] = []
        kept_refs: list[ActorRef] = []
        for position, current in zip(self._ring_positions, self._ring_refs, strict=True):
            if current != ref:
                kept_positions.append(position)
                kept_refs.append(current)
        self._ring_positions = kept_positions
        self._ring_refs = kept_refs

    @property
    def nodes(self) -> Sequence[ActorRef]:
        return tuple(self._nodes)

    def resolve(self, envelope: MessageEnvelope[Any]) -> ConsistentHashRouteResult:
        if not self._ring_positions:
            raise ValueError("consistent hash router has no nodes")
        key = self._key_fn(envelope)
        position = self._hash_value(key)
        index = bisect.bisect_left(self._ring_positions, position)
        if index == len(self._ring_positions):
            index = 0
        return ConsistentHashRouteResult(key=key, target=self._ring_refs[index])

    async def route(self, envelope: MessageEnvelope[Any]) -> ConsistentHashRouteResult:
        result = self.resolve(envelope)
        await self._send(result.target, envelope)
        return result
