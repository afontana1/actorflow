from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class ExponentialBackoff:
    min_seconds: float = 0.0
    factor: float = 2.0
    max_seconds: float = 60.0

    def delay(self, attempt: int) -> float:
        if attempt <= 0:
            return self.min_seconds
        delay = self.min_seconds * (self.factor ** max(attempt - 1, 0))
        return min(delay, self.max_seconds)
