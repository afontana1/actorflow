from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from actorflow.core.message import MessageEnvelope


@dataclass(frozen=True, slots=True)
class DeadLetter:
    recipient: str
    envelope: MessageEnvelope[Any]
    reason: str


class DeadLetterQueue:
    def __init__(self) -> None:
        self._items: list[DeadLetter] = []

    def add(self, letter: DeadLetter) -> None:
        self._items.append(letter)

    def add_dead_letter(self, recipient: str, envelope: MessageEnvelope[Any], reason: str) -> None:
        self.add(DeadLetter(recipient=recipient, envelope=envelope, reason=reason))

    def items(self) -> list[DeadLetter]:
        return list(self._items)

    def size(self) -> int:
        return len(self._items)
