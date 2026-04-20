from __future__ import annotations


class FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self._value = start

    def now(self) -> float:
        return self._value

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("seconds must be >= 0")
        self._value += seconds
