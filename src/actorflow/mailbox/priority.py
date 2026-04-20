from __future__ import annotations

import heapq
from itertools import count
from typing import Generic, TypeVar

from actorflow.exceptions import MailboxEmptyError

T = TypeVar("T")


class PriorityMailbox(Generic[T]):
    """A mailbox that pops higher-priority messages first.

    Messages are expected to expose a ``priority`` attribute. Higher numeric
    priority values are delivered before lower-priority values. Messages with
    the same priority preserve insertion order.
    """

    def __init__(self) -> None:
        self._items: list[tuple[int, int, T]] = []
        self._sequence = count()

    def push(self, msg: T) -> None:
        priority = getattr(msg, "priority", 0)
        heapq.heappush(self._items, (-priority, next(self._sequence), msg))

    def pop(self) -> T:
        if not self._items:
            raise MailboxEmptyError("mailbox is empty")
        _, _, msg = heapq.heappop(self._items)
        return msg

    def is_empty(self) -> bool:
        return not self._items

    def size(self) -> int:
        return len(self._items)
