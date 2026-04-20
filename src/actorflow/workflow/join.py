from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol


class JoinPolicy(Protocol):
    def is_satisfied(self, *, completed_predecessors: int, total_predecessors: int) -> bool: ...


@dataclass(frozen=True, slots=True)
class AllOfJoin:
    def is_satisfied(self, *, completed_predecessors: int, total_predecessors: int) -> bool:
        return completed_predecessors >= total_predecessors


@dataclass(frozen=True, slots=True)
class AnyOfJoin:
    def is_satisfied(self, *, completed_predecessors: int, total_predecessors: int) -> bool:
        return completed_predecessors >= 1


@dataclass(frozen=True, slots=True)
class CountJoin:
    count: int

    def is_satisfied(self, *, completed_predecessors: int, total_predecessors: int) -> bool:
        required = min(max(self.count, 0), total_predecessors)
        return completed_predecessors >= required
