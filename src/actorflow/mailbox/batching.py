from __future__ import annotations

from collections import deque
from typing import Deque, Generic, TypeVar

from actorflow.exceptions import MailboxEmptyError

T = TypeVar("T")


class BatchingMailbox(Generic[T]):
    """FIFO mailbox with efficient batch draining for throughput-heavy actors."""

    def __init__(self) -> None:
        self._items: Deque[T] = deque()

    def push(self, msg: T) -> None:
        self._items.append(msg)

    def pop(self) -> T:
        if not self._items:
            raise MailboxEmptyError("mailbox is empty")
        return self._items.popleft()

    def pop_many(self, max_items: int) -> list[T]:
        if max_items <= 0:
            return []
        items: list[T] = []
        for _ in range(min(max_items, len(self._items))):
            items.append(self._items.popleft())
        return items

    def is_empty(self) -> bool:
        return not self._items

    def size(self) -> int:
        return len(self._items)
